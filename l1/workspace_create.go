package l1

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"time"
	"unicode/utf8"

	"github.com/Derek-X-Wang/wefty/contract"
	"github.com/Derek-X-Wang/wefty/internal/durable"
	"github.com/Derek-X-Wang/wefty/l1/internal/workspaceblob"
	"golang.org/x/sys/unix"
)

// This file is the internal creation entry for a new Workspace. Nothing in
// production calls it: there is no route, command, flag or background work, and
// OpenStore does not install workspaceSchema, so opening, upgrading or
// preflighting a database neither changes its format nor touches a Workspace
// root. Without the schema every entry here refuses before it writes a file.
//
// Before a product caller may use it, L1 still needs:
//   - workspaceSchema in Store.initialize, as a reviewed format change (it moves
//     the upgrade fingerprint, so older binaries cannot be restored after it);
//   - an operator setting for the private root, and rules for moving or
//     restoring a database together with its root;
//   - an authenticated owner, and the Workspace and total size limits;
//   - the Workspace lock, removal, and a cleaner for unpublished directories
//     that obeys the ownership rules on workspaceblob.Store.ConfirmTree.

// workspaceSchema is the unregistered Workspace metadata. A creation receipt
// keeps its own copy of the result, so a replay does not depend on rows that
// later change. A publication receipt references an immutable version and
// retains the revision and format that publication committed.
const workspaceSchema = `
CREATE TABLE workspace_root_binding (
  singleton INTEGER PRIMARY KEY CHECK(singleton=1),
  binding TEXT NOT NULL CHECK(binding<>''),
  created_ns INTEGER NOT NULL
);
CREATE TABLE workspaces (
  workspace_id TEXT PRIMARY KEY,
  owner TEXT NOT NULL CHECK(owner<>''),
  name TEXT NOT NULL CHECK(name<>''),
  object_format TEXT NOT NULL CHECK(object_format IN ('sha1', 'sha256')),
  created_ns INTEGER NOT NULL
);
CREATE TABLE workspace_versions (
  workspace_id TEXT NOT NULL REFERENCES workspaces(workspace_id),
  version_id TEXT NOT NULL UNIQUE,
  parent_version_id TEXT,
  tree_oid TEXT NOT NULL,
  tree_sha256 TEXT NOT NULL,
  tree_bytes INTEGER NOT NULL CHECK(tree_bytes>=0),
  writer TEXT NOT NULL CHECK(writer<>''),
  created_ns INTEGER NOT NULL,
  verified_empty_root_binding TEXT CHECK(verified_empty_root_binding IS NULL OR (verified_empty_root_binding<>'' AND tree_bytes=0)),
  verified_nonempty_references BLOB CHECK(verified_nonempty_references IS NULL OR (verified_empty_root_binding IS NULL AND tree_bytes>0)),
  PRIMARY KEY(workspace_id, version_id),
  FOREIGN KEY(workspace_id, parent_version_id) REFERENCES workspace_versions(workspace_id, version_id)
);
CREATE TABLE workspace_refs (
  workspace_id TEXT NOT NULL,
  name TEXT NOT NULL CHECK(name<>''),
  version_id TEXT NOT NULL,
  revision INTEGER NOT NULL CHECK(revision>=1),
  updated_ns INTEGER NOT NULL,
  PRIMARY KEY(workspace_id, name),
  FOREIGN KEY(workspace_id, version_id) REFERENCES workspace_versions(workspace_id, version_id)
);
CREATE TABLE workspace_create_receipts (
  owner TEXT NOT NULL,
  idempotency_key TEXT NOT NULL,
  request_hash TEXT NOT NULL,
  result_json BLOB NOT NULL,
  created_ns INTEGER NOT NULL,
  PRIMARY KEY(owner, idempotency_key)
);
CREATE TABLE workspace_publish_receipts (
  workspace_id TEXT NOT NULL,
  owner TEXT NOT NULL CHECK(owner<>''),
  idempotency_key TEXT NOT NULL CHECK(idempotency_key<>''),
  request_hash TEXT NOT NULL CHECK(request_hash<>''),
  version_id TEXT NOT NULL UNIQUE,
  head_revision INTEGER NOT NULL CHECK(head_revision>1),
  object_format TEXT NOT NULL CHECK(object_format IN ('sha1', 'sha256')),
  PRIMARY KEY(workspace_id, owner, idempotency_key),
  FOREIGN KEY(workspace_id, version_id) REFERENCES workspace_versions(workspace_id, version_id)
);`

const (
	workspaceRootMarker = "wefty-workspace-root"
	workspaceHeadRef    = "head"
)

// workspaceRoot is proof that store's database and one private directory name
// each other. Creation is a method on it, so a root can never be used with
// another Store, such as one opened on a copy of the same database.
type workspaceRoot struct {
	store   *Store
	dir     *os.Root
	binding string
}

func (r *workspaceRoot) Close() error { return r.dir.Close() }

// syncWorkspaceRootParent is a test seam for the sync before the first claim.
var syncWorkspaceRootParent = durable.SyncDir

// openWorkspaceRoot opens the explicit private root at path, claiming it for
// this database the first time. It never derives a root from the database's
// folder, which sibling databases and preflight copies share.
//
// The caller must durably provision the root's ancestors and any symlinks used
// to reach it, and keep the paths stable through opening and use. This entry
// syncs the root's actual parent before its first claim. The caller also keeps
// the private root exclusively under L1 control; the initialization lock
// coordinates L1 callers that obey this contract.
//
// The binding names the root's real path, the real path of the database file
// SQLite has open, and the database's authority instance. The same bytes are
// kept in a marker in the root and in the database. A copied or moved database,
// a copied or moved root, a sibling database and a second root all fail to match
// and are refused; nothing found is replaced or removed. Restoring older
// contents at the same database path is not detectable here.
func (s *Store) openWorkspaceRoot(ctx context.Context, path string) (*workspaceRoot, error) {
	return s.openWorkspaceRootWithClaim(ctx, path, true)
}

// openExistingWorkspaceRoot verifies an already recorded binding and opens its
// private root without claiming or creating anything. It requires the same
// trusted, stable root path as openWorkspaceRoot. No product caller uses it.
func (s *Store) openExistingWorkspaceRoot(ctx context.Context, path string) (*workspaceRoot, error) {
	return s.openWorkspaceRootWithClaim(ctx, path, false)
}

func (s *Store) openWorkspaceRootWithClaim(ctx context.Context, path string, allowClaim bool) (root *workspaceRoot, err error) {
	if !filepath.IsAbs(path) || filepath.Clean(path) != path {
		return nil, protocolError(contract.ErrorInvalidRequest, "Workspace root must be a clean absolute path")
	}
	// Read first, so a database without the schema leaves the disk untouched.
	var stored, database string
	if err := s.withReadSnapshot(ctx, nil, func(ctx context.Context, reads readModel) error {
		var err error
		stored, database, err = reads.workspaceRootBinding(ctx)
		return err
	}); err != nil {
		return nil, snapshotReadError(err, "read Workspace root binding")
	}
	var write *writeTransaction
	if stored == "" {
		if !allowClaim {
			return nil, protocolError(contract.ErrorConflict, "database has no Workspace root binding")
		}
		// Serialize the first claim across all connections to this database,
		// including callers choosing different roots. The earlier snapshot is
		// only an admission check. Acquire the database before the root lock.
		write, err = s.beginWriteTransaction(ctx, nil)
		if err != nil {
			return nil, internalError(err, "begin Workspace root binding")
		}
		defer write.rollback()
		stored, database, err = write.decisionReads().workspaceRootBinding(write.ctx)
		if err != nil {
			return nil, internalError(err, "read Workspace root binding")
		}
	}
	if stored == "" {
		var populated bool
		if err := write.tx.QueryRowContext(write.ctx, `SELECT EXISTS(SELECT 1 FROM workspaces)
			OR EXISTS(SELECT 1 FROM workspace_versions) OR EXISTS(SELECT 1 FROM workspace_refs)
			OR EXISTS(SELECT 1 FROM workspace_create_receipts)`).Scan(&populated); err != nil {
			return nil, internalError(err, "inspect unbound Workspace metadata")
		}
		// An older fixture schema may have no publication receipt table. If it
		// exists, even orphaned receipt metadata must prevent claiming a root.
		if !populated {
			var hasReceipts bool
			if err := write.tx.QueryRowContext(write.ctx, `SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name COLLATE NOCASE='workspace_publish_receipts')`).Scan(&hasReceipts); err != nil {
				return nil, internalError(err, "inspect Workspace publication receipt schema")
			}
			if hasReceipts {
				if err := write.tx.QueryRowContext(write.ctx, `SELECT EXISTS(SELECT 1 FROM workspace_publish_receipts)`).Scan(&populated); err != nil {
					return nil, internalError(err, "inspect unbound Workspace publication receipts")
				}
			}
		}
		if populated {
			return nil, protocolError(contract.ErrorConflict, "unbound database already records Workspaces")
		}
		if err := durable.MkdirAll(path, "", 0o700); err != nil {
			return nil, internalError(err, "create Workspace root")
		}
	}
	if path, err = filepath.EvalSymlinks(path); err != nil {
		return nil, internalError(err, "resolve Workspace root")
	}
	if database, err = filepath.EvalSymlinks(database); err != nil {
		return nil, internalError(err, "resolve Workspace database")
	}
	binding := fmt.Sprintf("wefty workspace root v1\nroot %q\ndatabase %q\nauthority %s\n",
		path, database, deploymentIDHash(s.deploymentID))
	if stored != "" && stored != binding {
		return nil, protocolError(contract.ErrorConflict, "database is bound to a different Workspace root, path or authority instance")
	}
	dir, err := os.OpenRoot(path)
	if err != nil {
		return nil, internalError(err, "open Workspace root")
	}
	defer func() {
		if err != nil {
			_ = dir.Close()
		}
	}()
	rootFile, err := dir.Open(".")
	if err != nil {
		return nil, internalError(err, "hold Workspace root")
	}
	defer rootFile.Close()
	if stored == "" {
		// Another database has its own SQLite lock. Lock the directory inode
		// too, without waiting under the database write lock. No lock file is
		// needed and process exit releases both locks.
		if err := unix.Flock(int(rootFile.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
			if errors.Is(err, unix.EWOULDBLOCK) {
				return nil, protocolError(contract.ErrorUnavailable, "Workspace root initialization is busy; retry")
			}
			return nil, internalError(err, "lock Workspace root")
		}
		defer unix.Flock(int(rootFile.Fd()), unix.LOCK_UN)
	}
	info, err := rootFile.Stat()
	if err != nil {
		return nil, internalError(err, "inspect Workspace root")
	}
	if !workspacePrivateDirectory(info) {
		return nil, protocolError(contract.ErrorConflict, "Workspace root must be private to its owner")
	}
	if !workspaceRootEntryMatches(path, info) {
		return nil, protocolError(contract.ErrorConflict, "Workspace root directory identity changed")
	}
	if stored == "" {
		parent, err := os.OpenRoot(filepath.Dir(path))
		if err != nil {
			return nil, internalError(err, "open Workspace root parent")
		}
		defer parent.Close()
		// MkdirAll syncs the lexical parent, which can differ from the real
		// parent when the root itself is a symlink. Sync the resolved root's
		// entry even if MkdirAll memoized an earlier sync of the supplied path.
		if !workspaceSameEntry(parent, filepath.Base(path), info) || !workspaceRootEntryMatches(path, info) {
			return nil, protocolError(contract.ErrorConflict, "Workspace root directory identity changed")
		}
		if err := syncWorkspaceRootParent(parent); err != nil {
			return nil, internalError(err, "sync Workspace root parent")
		}
		if !workspaceSameEntry(parent, filepath.Base(path), info) || !workspaceRootEntryMatches(path, info) {
			return nil, protocolError(contract.ErrorConflict, "Workspace root directory identity changed")
		}
		if err := claimWorkspaceRoot(dir, rootFile, binding); err != nil {
			return nil, err
		}
		if !workspaceSameEntry(parent, filepath.Base(path), info) || !workspaceRootEntryMatches(path, info) {
			return nil, protocolError(contract.ErrorConflict, "Workspace root directory identity changed")
		}
		if err := s.recordWorkspaceRoot(ctx, write, binding, database); err != nil {
			return nil, err
		}
	} else {
		marker, _, err := openWorkspaceMarker(dir, rootFile, binding)
		if err != nil {
			return nil, err
		}
		if err := marker.Close(); err != nil {
			return nil, internalError(err, "close Workspace root marker")
		}
	}
	return &workspaceRoot{store: s, dir: dir, binding: binding}, nil
}

func workspaceOwned(info os.FileInfo) bool {
	stat, ok := info.Sys().(*syscall.Stat_t)
	return ok && stat.Uid == uint32(os.Geteuid())
}

func workspacePrivateDirectory(info os.FileInfo) bool {
	return info.IsDir() && workspaceOwned(info) && info.Mode().Perm()&0o077 == 0
}

func workspaceRootEntryMatches(path string, held os.FileInfo) bool {
	entry, err := os.Lstat(path)
	return err == nil && workspacePrivateDirectory(entry) && entry.Mode() == held.Mode() && os.SameFile(entry, held)
}

func workspaceSameEntry(dir *os.Root, name string, held os.FileInfo) bool {
	entry, err := dir.Lstat(name)
	return err == nil && entry.Mode() == held.Mode() && workspaceOwned(entry) && os.SameFile(entry, held)
}

// Read the exact file that will be synced. A staging name can never establish
// authority: only the published marker is opened here.
func openWorkspaceMarker(dir *os.Root, rootFile *os.File, binding string) (marker *os.File, info os.FileInfo, err error) {
	refusal := protocolError(contract.ErrorConflict, "Workspace root does not hold this database's marker")
	before, err := dir.Lstat(workspaceRootMarker)
	if err != nil || before.Mode() != 0o600 || !workspaceOwned(before) || before.Size() != int64(len(binding)) {
		return nil, nil, refusal
	}
	fd, err := unix.Openat(int(rootFile.Fd()), workspaceRootMarker, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, nil, refusal
	}
	file := os.NewFile(uintptr(fd), workspaceRootMarker)
	if file == nil {
		_ = unix.Close(fd)
		return nil, nil, internalError(errors.New("invalid marker descriptor"), "hold Workspace root marker")
	}
	defer func() {
		if err != nil {
			_ = file.Close()
		}
	}()
	info, err = file.Stat()
	if err != nil || info.Mode() != before.Mode() || !workspaceOwned(info) || info.Size() != before.Size() || !os.SameFile(before, info) || !workspaceSameEntry(dir, workspaceRootMarker, info) {
		return nil, nil, refusal
	}
	payload, err := io.ReadAll(io.LimitReader(file, int64(len(binding))+1))
	if err != nil || string(payload) != binding {
		return nil, nil, refusal
	}
	return file, info, nil
}

// durable.CreateFile publishes a synced unique stage with a hardlink. If it
// was interrupted just after linking, exactly one stage can still name the
// marker's inode. Preserve that name, and refuse every other extra entry.
func workspaceClaimLayout(dir *os.Root, marker os.FileInfo) (storage bool, err error) {
	entries, err := fs.ReadDir(dir.FS(), ".")
	if err != nil {
		return false, internalError(err, "list Workspace root")
	}
	links := uint64(1)
	for _, entry := range entries {
		name := entry.Name()
		switch name {
		case workspaceRootMarker:
			continue
		case "workspaces":
			storage = true
		default:
			suffix, staged := strings.CutPrefix(name, workspaceRootMarker+durable.StagingSuffix+"-")
			decoded, decodeErr := hex.DecodeString(suffix)
			if !staged || len(decoded) != 8 || decodeErr != nil || suffix != hex.EncodeToString(decoded) || links != 1 || !workspaceSameEntry(dir, name, marker) {
				return false, protocolError(contract.ErrorConflict, "Workspace root holds unknown files")
			}
			links++
		}
	}
	stat, ok := marker.Sys().(*syscall.Stat_t)
	if !ok || uint64(stat.Nlink) != links || !workspaceSameEntry(dir, workspaceRootMarker, marker) {
		return false, protocolError(contract.ErrorConflict, "Workspace root marker identity or links changed")
	}
	return storage, nil
}

// claimWorkspaceRoot runs under both initialization locks. An unbound root
// must have no Workspace contents. Unknown entries are never removed, even
// if their names resemble a stage or their bytes match the marker.
func claimWorkspaceRoot(dir *os.Root, rootFile *os.File, binding string) (err error) {
	entries, err := fs.ReadDir(dir.FS(), ".")
	if err != nil {
		return internalError(err, "list Workspace root")
	}
	if len(entries) == 0 {
		if err := durable.CreateFile(dir, workspaceRootMarker, []byte(binding), 0o600); err != nil {
			return internalError(err, "mark Workspace root")
		}
	}
	marker, info, err := openWorkspaceMarker(dir, rootFile, binding)
	if err != nil {
		return err
	}
	defer func() {
		if closeErr := marker.Close(); err == nil && closeErr != nil {
			err = internalError(closeErr, "close Workspace root marker")
		}
	}()
	storage, err := workspaceClaimLayout(dir, info)
	if err != nil {
		return err
	}
	if err := marker.Sync(); err != nil {
		return internalError(err, "sync Workspace root marker")
	}
	if !storage {
		// Confirm publication before creating any storage entries, including
		// when a predecessor stopped before syncing the final marker name.
		if err := durable.SyncDir(dir); err != nil {
			return internalError(err, "sync Workspace root")
		}
		if err := dir.Mkdir("workspaces", 0o700); err != nil {
			return internalError(err, "create Workspace directory")
		}
	}
	before, err := dir.Lstat("workspaces")
	if err != nil || !workspacePrivateDirectory(before) {
		return protocolError(contract.ErrorConflict, "Workspace storage must be a private directory")
	}
	workspaces, err := dir.OpenRoot("workspaces")
	if err != nil {
		return internalError(err, "open Workspace directory")
	}
	defer workspaces.Close()
	held, err := workspaces.Stat(".")
	if err != nil || !workspacePrivateDirectory(held) || !os.SameFile(before, held) || !workspaceSameEntry(dir, "workspaces", held) {
		return protocolError(contract.ErrorConflict, "Workspace directory identity changed")
	}
	contents, err := fs.ReadDir(workspaces.FS(), ".")
	if err != nil {
		return internalError(err, "list Workspace directory")
	}
	if len(contents) != 0 {
		return protocolError(contract.ErrorConflict, "Workspace root already holds files that this database does not record")
	}
	if err := durable.SyncDir(workspaces); err != nil {
		return internalError(err, "sync Workspace directory")
	}
	if err := durable.SyncDir(dir); err != nil {
		return internalError(err, "sync Workspace root")
	}
	// Recheck the held identities before the binding may become visible.
	after, err := marker.Stat()
	if err != nil {
		return internalError(err, "inspect Workspace root marker")
	}
	if after.Mode() != info.Mode() || after.Size() != info.Size() || !workspaceOwned(after) {
		return protocolError(contract.ErrorConflict, "Workspace root marker changed during confirmation")
	}
	storage, err = workspaceClaimLayout(dir, after)
	if err != nil {
		return err
	}
	if !storage || !workspaceSameEntry(dir, "workspaces", held) {
		return protocolError(contract.ErrorConflict, "Workspace directory identity changed")
	}
	return nil
}

// recordWorkspaceRoot uses the transaction that authorized the filesystem
// claim. A failed commit may be visible now or after recovery; only a retry
// with the same database, authority and root is safe.
func (s *Store) recordWorkspaceRoot(ctx context.Context, write *writeTransaction, binding, database string) error {
	if _, err := write.tx.ExecContext(write.ctx, `INSERT INTO workspace_root_binding(singleton, binding, created_ns)
		VALUES(1, ?, ?)`, binding, write.at.UnixNano()); err != nil {
		return internalError(err, "store Workspace root binding")
	}
	if err := s.reconfigurationCheckpoint("workspace_root_recorded"); err != nil {
		return err
	}
	commitErr := write.commit()
	if commitErr == nil {
		commitErr = s.reconfigurationCheckpoint("workspace_root_committed")
	}
	if commitErr == nil {
		return nil
	}
	_ = write.rollback()
	var stored, observedDatabase string
	readErr := s.withReadSnapshot(context.WithoutCancel(ctx), nil, func(ctx context.Context, reads readModel) error {
		var err error
		stored, observedDatabase, err = reads.workspaceRootBinding(ctx)
		if err != nil {
			return err
		}
		observedDatabase, err = filepath.EvalSymlinks(observedDatabase)
		return err
	})
	if readErr == nil && observedDatabase == database && stored == binding {
		return nil
	}
	if readErr == nil && (observedDatabase != database || stored != "") {
		return protocolError(contract.ErrorConflict, "database was bound to a different Workspace root")
	}
	return &Error{Code: contract.ErrorUnavailable,
		Message: "Workspace root binding outcome is unknown; retry the same root with the same database",
		Cause:   errors.Join(commitErr, readErr),
		Details: map[string]any{"reason": "workspace_root_binding_outcome_unknown"}}
}

// workspaceRootBinding returns the recorded binding, empty if there is none,
// and the file that SQLite has open as this connection's main database.
func (r *databaseReads) workspaceRootBinding(ctx context.Context) (binding, database string, err error) {
	err = r.q.QueryRowContext(ctx, `SELECT binding FROM workspace_root_binding WHERE singleton=1`).Scan(&binding)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return "", "", err
	}
	// The main database is always the first row.
	var sequence int
	var name string
	if err := r.q.QueryRowContext(ctx, `PRAGMA database_list`).Scan(&sequence, &name, &database); err != nil {
		return "", "", err
	}
	if name != "main" || database == "" {
		return "", "", fmt.Errorf("l1: main database has no file")
	}
	return binding, database, nil
}

// workspaceCreateRequest is one owner's request. The caller must take Owner from
// an authenticated principal. ObjectFormat is fixed for the Workspace's life and
// has no default here.
type workspaceCreateRequest struct {
	Owner          string
	IdempotencyKey string
	Name           string
	ObjectFormat   workspaceblob.ObjectFormat
}

// workspaceCreation is the state that creation committed. Later head moves do
// not change it.
type workspaceCreation struct {
	WorkspaceID  string                     `json:"workspace_id"`
	Owner        string                     `json:"owner"`
	Name         string                     `json:"name"`
	ObjectFormat workspaceblob.ObjectFormat `json:"object_format"`
	VersionID    string                     `json:"version_id"`
	Tree         workspaceblob.Tree         `json:"tree"`
	HeadRevision int64                      `json:"head_revision"`
	CreatedAt    time.Time                  `json:"created_at"`
}

// hash validates the request and digests every field that a replay must repeat.
// Owner and IdempotencyKey select the receipt instead.
func (request workspaceCreateRequest) hash() (string, error) {
	for _, field := range []struct{ name, value string }{
		{"owner", request.Owner}, {"idempotency_key", request.IdempotencyKey}, {"name", request.Name},
	} {
		// JSON replaces invalid UTF-8, which would make different requests equal.
		if field.value == "" || field.value != strings.TrimSpace(field.value) || len(field.value) > 255 || !utf8.ValidString(field.value) {
			return "", protocolError(contract.ErrorInvalidRequest,
				"Workspace %s must contain between 1 and 255 bytes of UTF-8 without surrounding space", field.name)
		}
	}
	if request.ObjectFormat != workspaceblob.SHA1 && request.ObjectFormat != workspaceblob.SHA256 {
		return "", protocolError(contract.ErrorInvalidRequest, "Workspace object format must be sha1 or sha256")
	}
	payload, err := json.Marshal(struct {
		Name         string                     `json:"name"`
		ObjectFormat workspaceblob.ObjectFormat `json:"object_format"`
	}{request.Name, request.ObjectFormat})
	if err != nil {
		return "", internalError(err, "encode Workspace creation request")
	}
	sum := sha256.Sum256(payload)
	return hex.EncodeToString(sum[:]), nil
}

// createEmpty creates one Workspace whose first version is the empty tree, or
// returns the original result if the owner already used this key for the same
// request. The files are durable before any row names them, and the Workspace,
// version (including its verified-empty reference marker on the new schema),
// head at revision 1 and receipt commit together.
//
// Files are prepared without holding SQLite's write lock. The fresh random ID
// and the exclusive directory make this call their only owner (see
// workspaceblob.Store.ConfirmTree). A failed or losing call leaves its
// unpublished directory in place: this entry deletes nothing.
func (r *workspaceRoot) createEmpty(ctx context.Context, request workspaceCreateRequest) (workspaceCreation, bool, error) {
	requestHash, err := request.hash()
	if err != nil {
		return workspaceCreation{}, false, err
	}
	original, found, err := r.store.readWorkspaceCreation(ctx, request, requestHash)
	if err != nil || found {
		return original, found, err
	}
	workspaceID := newID("workspace")
	tree, err := prepareEmptyWorkspace(r.dir, workspaceID, request.ObjectFormat)
	if err != nil {
		return workspaceCreation{}, false, internalError(err, "prepare Workspace files")
	}
	if err := r.store.reconfigurationCheckpoint("workspace_create_prepared"); err != nil {
		return workspaceCreation{}, false, err
	}
	return r.publishWorkspace(ctx, request, workspaceID, tree, nil)
}

func prepareEmptyWorkspace(root *os.Root, workspaceID string, format workspaceblob.ObjectFormat) (tree workspaceblob.Tree, err error) {
	store, err := workspaceblob.Create(root, workspaceID, format)
	if err != nil {
		return workspaceblob.Tree{}, err
	}
	defer func() { err = errors.Join(err, store.Close()) }()
	if tree, err = store.PutTree(nil, nil); err != nil {
		return workspaceblob.Tree{}, err
	}
	// The empty tree is one object with no body and no entries.
	return tree, store.ConfirmTree(tree, nil, workspaceblob.ConfirmationLimits{
		Depth: 1, Objects: 1, Entries: 1, RawBytes: 1, StoredBytes: 1 << 10,
	})
}

// workspaceNonemptyInitialVersion describes the verified children of a fresh
// destination's first tree and the explicit source selection for its receipt.
// The selection is an intent identifier, not evidence of source read authority
// or of a transfer. There is no registered caller for this publication path.
type workspaceNonemptyInitialVersion struct {
	sourceWorkspaceID string
	sourceVersionID   string
	references        map[string]workspaceblob.ObjectRef
}

// The caller must have exclusively created workspaceID with workspaceblob.Create
// and keep that unpublished directory exclusively owned until the outcome is
// known, as required by ConfirmTree. For a nonempty initial version, references
// must be the exact result of ConfirmTreeReferences on that destination under
// workspaceReferenceLimits, and remain stable throughout this call. This step
// only publishes metadata; all filesystem preparation precedes the transaction.
// A future transfer caller must integrate the final source authority decision
// into the same write transaction, including before returning a replay.
func (r *workspaceRoot) publishWorkspace(ctx context.Context, request workspaceCreateRequest, workspaceID string, tree workspaceblob.Tree, nonempty *workspaceNonemptyInitialVersion) (workspaceCreation, bool, error) {
	requestHash, err := request.hash()
	if err != nil {
		return workspaceCreation{}, false, err
	}
	versionID := newID("workspace_version")
	var referenceData []byte
	if nonempty != nil {
		if !workspaceLifecycleIDPattern.MatchString(workspaceID) || !workspaceLifecycleIDPattern.MatchString(nonempty.sourceWorkspaceID) ||
			workspaceID == nonempty.sourceWorkspaceID || !validWorkspaceText(nonempty.sourceVersionID) {
			return workspaceCreation{}, false, protocolError(contract.ErrorInvalidRequest, "fresh destination and exact source Workspace version are required")
		}
		record := workspaceNonemptyReferenceRecord{
			WorkspaceID: workspaceID, VersionID: versionID, RootBinding: r.binding,
			ObjectFormat: request.ObjectFormat, Tree: tree, ChildCount: len(nonempty.references), References: nonempty.references,
		}
		referenceData, err = record.encode()
		if err != nil {
			return workspaceCreation{}, false, err
		}
		// Stable across separately prepared fresh directories. Keep the empty
		// creation hash unchanged, and scope the nonempty intent to the creator,
		// exact source selection and confirmed content, not the new IDs.
		payload, err := json.Marshal(struct {
			Kind              string                             `json:"kind"`
			CreationHash      string                             `json:"creation_hash"`
			Creator           string                             `json:"creator"`
			SourceWorkspaceID string                             `json:"source_workspace_id"`
			SourceVersionID   string                             `json:"source_version_id"`
			Tree              workspaceblob.Tree                 `json:"tree"`
			References        map[string]workspaceblob.ObjectRef `json:"references"`
		}{
			Kind: "workspace-nonempty-creation-v1", CreationHash: requestHash, Creator: request.Owner,
			SourceWorkspaceID: nonempty.sourceWorkspaceID, SourceVersionID: nonempty.sourceVersionID,
			Tree: tree, References: nonempty.references,
		})
		if err != nil {
			return workspaceCreation{}, false, internalError(err, "encode Workspace nonempty creation request")
		}
		sum := sha256.Sum256(payload)
		requestHash = hex.EncodeToString(sum[:])
	} else if tree.Size != 0 {
		return workspaceCreation{}, false, protocolError(contract.ErrorConflict, "nonempty Workspace creation requires verified references")
	}

	s := r.store
	write, err := s.beginWriteTransaction(ctx, nil)
	if err != nil {
		return workspaceCreation{}, false, internalError(err, "begin Workspace creation")
	}
	defer write.rollback()
	// Another call with this key may have committed during preparation.
	original, found, err := write.decisionReads().workspaceCreation(write.ctx, request, requestHash)
	if err != nil || found {
		return original, found, err
	}
	binding, _, err := write.decisionReads().workspaceRootBinding(write.ctx)
	if err != nil {
		return workspaceCreation{}, false, internalError(err, "read Workspace root binding")
	}
	if binding == "" || binding != r.binding {
		return workspaceCreation{}, false, protocolError(contract.ErrorConflict, "Workspace root binding changed before creation")
	}
	creation := workspaceCreation{
		WorkspaceID: workspaceID, Owner: request.Owner, Name: request.Name, ObjectFormat: request.ObjectFormat,
		VersionID: versionID, Tree: tree, HeadRevision: 1, CreatedAt: write.at,
	}
	result, err := json.Marshal(creation)
	if err != nil {
		return workspaceCreation{}, false, internalError(err, "encode Workspace creation receipt")
	}
	now := write.at.UnixNano()
	// Inspect the schema in the publishing transaction before inserting any
	// rows. The old version layout supports creation but cannot record verified
	// completeness. Any insert error still aborts the whole transaction.
	versionStatement := `INSERT INTO workspace_versions(workspace_id, version_id, tree_oid, tree_sha256, tree_bytes, writer, created_ns, verified_empty_root_binding)
		VALUES(?, ?, ?, ?, ?, ?, ?, ?)`
	versionArguments := []any{creation.WorkspaceID, creation.VersionID, tree.OID, tree.SHA256, tree.Size, creation.Owner, now}
	if nonempty != nil {
		supported, err := write.decisionReads().workspaceReferenceSchema(write.ctx)
		if err != nil {
			return workspaceCreation{}, false, err
		}
		if !supported {
			return workspaceCreation{}, false, protocolError(contract.ErrorConflict, "Workspace schema has no nonempty reference records")
		}
		versionStatement = `INSERT INTO workspace_versions(workspace_id, version_id, tree_oid, tree_sha256, tree_bytes, writer, created_ns, verified_nonempty_references)
			VALUES(?, ?, ?, ?, ?, ?, ?, ?)`
		versionArguments = append(versionArguments, referenceData)
	} else {
		columns, err := sqliteTableColumns(write.ctx, write.tx, "workspace_versions")
		if err != nil {
			return workspaceCreation{}, false, internalError(err, "inspect Workspace version schema")
		}
		if slices.Contains(columns, "verified_empty_root_binding") {
			versionArguments = append(versionArguments, binding)
		} else {
			if !slices.Equal(columns, []string{"workspace_id", "version_id", "parent_version_id", "tree_oid", "tree_sha256", "tree_bytes", "writer", "created_ns"}) {
				return workspaceCreation{}, false, internalError(fmt.Errorf("unexpected Workspace version columns: %v", columns), "inspect Workspace version schema")
			}
			versionStatement = `INSERT INTO workspace_versions(workspace_id, version_id, tree_oid, tree_sha256, tree_bytes, writer, created_ns)
				VALUES(?, ?, ?, ?, ?, ?, ?)`
		}
	}
	for _, insert := range []struct {
		record, statement string
		arguments         []any
	}{
		{"Workspace", `INSERT INTO workspaces(workspace_id, owner, name, object_format, created_ns) VALUES(?, ?, ?, ?, ?)`,
			[]any{creation.WorkspaceID, creation.Owner, creation.Name, string(creation.ObjectFormat), now}},
		{"first Workspace version", versionStatement, versionArguments},
		{"Workspace head", `INSERT INTO workspace_refs(workspace_id, name, version_id, revision, updated_ns) VALUES(?, ?, ?, ?, ?)`,
			[]any{creation.WorkspaceID, workspaceHeadRef, creation.VersionID, creation.HeadRevision, now}},
		{"Workspace creation receipt", `INSERT INTO workspace_create_receipts(owner, idempotency_key, request_hash, result_json, created_ns)
			VALUES(?, ?, ?, ?, ?)`,
			[]any{request.Owner, request.IdempotencyKey, requestHash, result, now}},
	} {
		if _, err := write.tx.ExecContext(write.ctx, insert.statement, insert.arguments...); err != nil {
			return workspaceCreation{}, false, internalError(err, "store "+insert.record)
		}
	}
	if err := s.reconfigurationCheckpoint("workspace_create_recorded"); err != nil {
		return workspaceCreation{}, false, err
	}
	commitErr := write.commit()
	if commitErr == nil {
		commitErr = s.reconfigurationCheckpoint("workspace_create_committed")
	}
	if commitErr == nil {
		return creation, false, nil
	}
	// A commit error does not prove that nothing was committed. Read the receipt
	// once through the separate read pool, whose admission and hold limits bound
	// the wait. The caller's cancellation may be what interrupted the commit, so
	// it must not stop this read. SQLite syncs a WAL commit before readers can
	// see it, so a visible receipt is a success.
	settled, found, readErr := s.readWorkspaceCreation(context.WithoutCancel(ctx), request, requestHash)
	if found {
		return settled, settled.WorkspaceID != workspaceID, nil
	}
	if errorCode(readErr) == contract.ErrorIdempotencyConflict {
		return workspaceCreation{}, false, readErr
	}
	// An absent receipt is not proof either: a failed sync can leave a commit
	// that recovery later finds. Only the same key is safe to retry.
	return workspaceCreation{}, false, &Error{Code: contract.ErrorUnavailable,
		Message: "Workspace creation outcome is unknown; retry with the same idempotency key",
		Cause:   errors.Join(commitErr, readErr),
		Details: map[string]any{"reason": "workspace_create_outcome_unknown"}}
}

func (s *Store) readWorkspaceCreation(ctx context.Context, request workspaceCreateRequest, requestHash string) (creation workspaceCreation, found bool, err error) {
	err = s.withReadSnapshot(ctx, nil, func(ctx context.Context, reads readModel) error {
		var err error
		creation, found, err = reads.workspaceCreation(ctx, request, requestHash)
		return err
	})
	if err != nil {
		return workspaceCreation{}, false, snapshotReadError(err, "read Workspace creation")
	}
	return creation, found, nil
}

// workspaceCreation finds the owner's receipt for this key. A key that was used
// for a different request is a conflict.
func (r *databaseReads) workspaceCreation(ctx context.Context, request workspaceCreateRequest, requestHash string) (workspaceCreation, bool, error) {
	var storedHash string
	var result []byte
	err := r.q.QueryRowContext(ctx, `SELECT request_hash, result_json FROM workspace_create_receipts
		WHERE owner=? AND idempotency_key=?`, request.Owner, request.IdempotencyKey).Scan(&storedHash, &result)
	if errors.Is(err, sql.ErrNoRows) {
		return workspaceCreation{}, false, nil
	}
	if err != nil {
		return workspaceCreation{}, false, internalError(err, "read Workspace creation receipt")
	}
	if storedHash != requestHash {
		return workspaceCreation{}, false, protocolError(contract.ErrorIdempotencyConflict,
			"idempotency key %q was already used with a different Workspace request", request.IdempotencyKey)
	}
	var creation workspaceCreation
	if err := json.Unmarshal(result, &creation); err != nil {
		return workspaceCreation{}, false, internalError(err, "decode Workspace creation receipt")
	}
	return creation, true, nil
}
