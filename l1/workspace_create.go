package l1

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/Derek-X-Wang/wefty/contract"
	"github.com/Derek-X-Wang/wefty/internal/durable"
	"github.com/Derek-X-Wang/wefty/l1/internal/workspaceblob"
)

// This file is the internal creation entry for an empty Workspace. Nothing in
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

// workspaceSchema is the metadata that creation needs. A receipt keeps its own
// copy of the result, so a replay does not depend on rows that later change.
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
);`

const (
	workspaceRootMarker = "wefty-workspace-root"
	workspaceHeadRef    = "head"
)

// workspaceRoot is proof that store's database and one private directory name
// each other. Creation is a method on it, so a root can never be used with
// another Store, such as one opened on a copy of the same database.
type workspaceRoot struct {
	store *Store
	dir   *os.Root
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
// syncs the root's actual parent before its first claim.
//
// The binding names the root's real path, the real path of the database file
// SQLite has open, and the database's authority instance. The same bytes are
// kept in a marker in the root and in the database. A copied or moved database,
// a copied or moved root, a sibling database and a second root all fail to match
// and are refused; nothing found is replaced or removed. Restoring older
// contents at the same database path is not detectable here.
func (s *Store) openWorkspaceRoot(ctx context.Context, path string) (root *workspaceRoot, err error) {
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
	if stored == "" {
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
	info, err := dir.Stat(".")
	if err != nil {
		return nil, internalError(err, "inspect Workspace root")
	}
	if info.Mode().Perm()&0o077 != 0 {
		return nil, protocolError(contract.ErrorConflict, "Workspace root must be private to its owner")
	}
	if stored == "" {
		// MkdirAll syncs the lexical parent, which can differ from the real
		// parent when the root itself is a symlink. Sync the resolved root's
		// entry even if MkdirAll memoized an earlier sync of the supplied path.
		parent, err := os.OpenRoot(filepath.Dir(path))
		if err != nil {
			return nil, internalError(err, "open Workspace root parent")
		}
		defer parent.Close()
		if err := syncWorkspaceRootParent(parent); err != nil {
			return nil, internalError(err, "sync Workspace root parent")
		}
		if err := claimWorkspaceRoot(dir, binding); err != nil {
			return nil, err
		}
		if err := s.recordWorkspaceRoot(ctx, binding); err != nil {
			return nil, err
		}
	} else if !durable.Holds(dir, workspaceRootMarker, []byte(binding), 0o600) {
		return nil, protocolError(contract.ErrorConflict, "Workspace root does not hold this database's marker")
	}
	return &workspaceRoot{store: s, dir: dir}, nil
}

// claimWorkspaceRoot marks an empty directory. Publishing the marker never
// replaces a file, so of two databases exactly one can claim a root. A claim
// that stopped before its database row is finished only while the root still
// holds no Workspace; any other contents are refused.
func claimWorkspaceRoot(dir *os.Root, binding string) error {
	entries, err := fs.ReadDir(dir.FS(), ".")
	if err != nil {
		return internalError(err, "list Workspace root")
	}
	if len(entries) == 0 {
		if err := durable.CreateFile(dir, workspaceRootMarker, []byte(binding), 0o600); err != nil && !errors.Is(err, fs.ErrExist) {
			return internalError(err, "mark Workspace root")
		}
	}
	if !durable.Holds(dir, workspaceRootMarker, []byte(binding), 0o600) {
		return protocolError(contract.ErrorConflict, "Workspace root is not empty or belongs to another database")
	}
	// This also syncs a marker that an interrupted claim left unsynced.
	if err := durable.Mkdir(dir, "workspaces", 0o700); err != nil && !errors.Is(err, fs.ErrExist) {
		return internalError(err, "create Workspace directory")
	}
	if entries, err = fs.ReadDir(dir.FS(), "."); err != nil {
		return internalError(err, "list Workspace root")
	}
	workspaces, err := fs.ReadDir(dir.FS(), "workspaces")
	if err != nil {
		return internalError(err, "list Workspace directory")
	}
	if len(entries) != 2 || len(workspaces) != 0 {
		return protocolError(contract.ErrorConflict, "Workspace root already holds files that this database does not record")
	}
	return nil
}

// recordWorkspaceRoot is safe to repeat after an unclear commit: the next open
// finds either the same binding or a claim to finish.
func (s *Store) recordWorkspaceRoot(ctx context.Context, binding string) error {
	write, err := s.beginWriteTransaction(ctx, nil)
	if err != nil {
		return internalError(err, "begin Workspace root binding")
	}
	defer write.rollback()
	stored, _, err := write.decisionReads().workspaceRootBinding(write.ctx)
	if err != nil {
		return internalError(err, "read Workspace root binding")
	}
	if stored == binding {
		return nil
	}
	if stored != "" {
		return protocolError(contract.ErrorConflict, "database was bound to a different Workspace root")
	}
	if _, err := write.tx.ExecContext(write.ctx, `INSERT INTO workspace_root_binding(singleton, binding, created_ns)
		VALUES(1, ?, ?)`, binding, write.at.UnixNano()); err != nil {
		return internalError(err, "store Workspace root binding")
	}
	if err := write.commit(); err != nil {
		return internalError(err, "commit Workspace root binding")
	}
	return nil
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
// version, head at revision 1 and receipt commit together.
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
	return r.store.publishWorkspace(ctx, request, requestHash, workspaceID, tree)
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

func (s *Store) publishWorkspace(ctx context.Context, request workspaceCreateRequest, requestHash, workspaceID string, tree workspaceblob.Tree) (workspaceCreation, bool, error) {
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
	creation := workspaceCreation{
		WorkspaceID: workspaceID, Owner: request.Owner, Name: request.Name, ObjectFormat: request.ObjectFormat,
		VersionID: newID("workspace_version"), Tree: tree, HeadRevision: 1, CreatedAt: write.at,
	}
	result, err := json.Marshal(creation)
	if err != nil {
		return workspaceCreation{}, false, internalError(err, "encode Workspace creation receipt")
	}
	now := write.at.UnixNano()
	for _, insert := range []struct {
		record, statement string
		arguments         []any
	}{
		{"Workspace", `INSERT INTO workspaces(workspace_id, owner, name, object_format, created_ns) VALUES(?, ?, ?, ?, ?)`,
			[]any{creation.WorkspaceID, creation.Owner, creation.Name, string(creation.ObjectFormat), now}},
		{"first Workspace version", `INSERT INTO workspace_versions(workspace_id, version_id, tree_oid, tree_sha256, tree_bytes, writer, created_ns)
			VALUES(?, ?, ?, ?, ?, ?, ?)`,
			[]any{creation.WorkspaceID, creation.VersionID, tree.OID, tree.SHA256, tree.Size, creation.Owner, now}},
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
