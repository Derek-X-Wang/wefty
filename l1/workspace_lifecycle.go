package l1

import (
	"bytes"
	"context"
	"crypto/sha1"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/Derek-X-Wang/wefty/contract"
	"github.com/Derek-X-Wang/wefty/l1/internal/workspaceblob"
	"golang.org/x/sys/unix"
)

// This file provides the smallest internal, default-off, unregistered
// per-Workspace lifecycle guard and guarded version publication path. Nothing
// in production calls it: there is no endpoint, CLI command, service
// registration, background task, runtime flag or schema installation change.
//
// Participation is strictly opt-in and fail-closed:
//   - participating L1 callers acquire a non-blocking platform flock on the
//     opened, verified private directory <root>/workspaces/<workspaceID>
//     (zero new lock files or durable state);
//   - unmanaged paths (such as direct workspaceblob.Open or external processes
//     that do not acquire the directory flock) do not automatically cooperate;
//   - missing, released, mismatched or wrong-mode guards are refused before
//     touching SQLite or object files;
//   - lock ordering is always lifecycle guard (non-blocking) -> staged copy and
//     ConfirmTree with no SQLite write lock -> short SQLite write transaction
//     that serializes commit-time authority/head checks with metadata commit.
//     Callers must never wait on a lifecycle lock while holding SQLite's write
//     lock, and must never hold SQLite's write lock during staged copy.

type workspaceLockMode uint8

const (
	workspaceLockShared workspaceLockMode = iota + 1
	workspaceLockExclusive
)

var workspaceLifecycleIDPattern = regexp.MustCompile(`^workspace_[0-9a-f]{32}$`)

// workspaceLifecycleGuard holds an active platform flock on the opened,
// verified private Workspace directory inode. Active guarded operations pin
// the guard via beginUse so concurrent Close refuses new uses immediately and
// defers unlocking and closing the underlying descriptors until the last
// active use finishes; process exit releases them via the kernel.
type workspaceLifecycleGuard struct {
	root        *workspaceRoot
	workspaceID string
	mode        workspaceLockMode

	mu         sync.Mutex
	closing    bool
	released   bool
	activeUses int
	wsRoot     *os.Root
	lockFile   *os.File
	wsInfo     os.FileInfo
	parentInfo os.FileInfo
}

// workspaceGuardUse pins one active guarded operation onto its
// workspaceLifecycleGuard so Close cannot release the underlying flock while
// staged copy, SQLite commit, uncertain-commit readback, or an exclusive
// callback is still in flight.
type workspaceGuardUse struct {
	guard       *workspaceLifecycleGuard
	root        *workspaceRoot
	workspaceID string
	active      bool // protected by guard.mu
}

// acquireWorkspaceLifecycleGuard acquires a non-blocking shared or exclusive
// flock on the opened private Workspace directory <root>/workspaces/<id>.
// It never touches SQLite, never creates or adopts directories, and re-verifies
// directory identity after acquiring the flock so an unlinked or replaced
// directory inode is never trusted.
func (r *workspaceRoot) acquireWorkspaceLifecycleGuard(workspaceID string, mode workspaceLockMode) (guard *workspaceLifecycleGuard, err error) {
	if r == nil || r.store == nil || r.dir == nil {
		return nil, protocolError(contract.ErrorConflict, "Workspace root is not open")
	}
	if !workspaceLifecycleIDPattern.MatchString(workspaceID) {
		return nil, protocolError(contract.ErrorInvalidRequest, "invalid Workspace ID")
	}
	var how int
	switch mode {
	case workspaceLockShared:
		how = unix.LOCK_SH | unix.LOCK_NB
	case workspaceLockExclusive:
		how = unix.LOCK_EX | unix.LOCK_NB
	default:
		return nil, protocolError(contract.ErrorInvalidRequest, "invalid Workspace lifecycle lock mode")
	}

	workspaces, workspacesInfo, err := openWorkspacePrivateSubdir(r.dir, "workspaces", false)
	if err != nil {
		return nil, err
	}
	defer workspaces.Close()

	wsRoot, wsInfo, err := openWorkspacePrivateSubdir(workspaces, workspaceID, true)
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			_ = wsRoot.Close()
		}
	}()

	lockFile, err := wsRoot.Open(".")
	if err != nil {
		return nil, internalError(err, "hold Workspace directory")
	}
	locked := false
	defer func() {
		if err != nil {
			if locked {
				_ = unix.Flock(int(lockFile.Fd()), unix.LOCK_UN)
			}
			_ = lockFile.Close()
		}
	}()

	held, err := lockFile.Stat()
	if err != nil {
		return nil, internalError(err, "inspect Workspace directory")
	}
	if !workspacePrivateDirectory(held) || !os.SameFile(wsInfo, held) || !workspaceSameEntry(workspaces, workspaceID, held) {
		return nil, protocolError(contract.ErrorConflict, "Workspace directory identity changed")
	}

	if flockErr := flockNonBlocking(int(lockFile.Fd()), how); flockErr != nil {
		if errors.Is(flockErr, unix.EWOULDBLOCK) || errors.Is(flockErr, unix.EAGAIN) {
			return nil, &Error{
				Code:    contract.ErrorUnavailable,
				Message: "Workspace lifecycle lock is busy",
				Cause:   flockErr,
				Details: map[string]any{"reason": "workspace_lifecycle_lock_busy"},
			}
		}
		return nil, internalError(flockErr, "lock Workspace directory")
	}
	locked = true

	// Re-verify after flock so a directory that was unlinked or swapped before
	// acquisition never confers a valid guard.
	after, err := lockFile.Stat()
	if err != nil {
		return nil, internalError(err, "verify locked Workspace directory")
	}
	if !workspacePrivateDirectory(after) || !os.SameFile(held, after) ||
		!workspaceSameEntry(workspaces, workspaceID, after) ||
		!workspaceSameEntry(r.dir, "workspaces", workspacesInfo) {
		return nil, protocolError(contract.ErrorConflict, "Workspace directory identity changed during lock acquisition")
	}

	return &workspaceLifecycleGuard{
		root:        r,
		workspaceID: workspaceID,
		mode:        mode,
		wsRoot:      wsRoot,
		lockFile:    lockFile,
		wsInfo:      after,
		parentInfo:  workspacesInfo,
	}, nil
}

func (g *workspaceLifecycleGuard) Close() error {
	if g == nil {
		return nil
	}
	g.mu.Lock()
	if g.released {
		g.mu.Unlock()
		return nil
	}
	g.closing = true
	if g.activeUses > 0 {
		// Refuse all new uses immediately, and defer unlocking/closing the
		// flock until the last active use releases. Never block here so an
		// active operation or its hook cannot deadlock on Close.
		g.mu.Unlock()
		return nil
	}
	lockFile, wsRoot := g.detachHandlesLocked()
	g.mu.Unlock()
	return releaseWorkspaceLockHandles(lockFile, wsRoot)
}

func (g *workspaceLifecycleGuard) detachHandlesLocked() (*os.File, *os.Root) {
	g.released = true
	lockFile := g.lockFile
	wsRoot := g.wsRoot
	g.lockFile = nil
	g.wsRoot = nil
	return lockFile, wsRoot
}

func releaseWorkspaceLockHandles(lockFile *os.File, wsRoot *os.Root) error {
	var unlockErr, fileErr, rootErr error
	if lockFile != nil {
		unlockErr = unix.Flock(int(lockFile.Fd()), unix.LOCK_UN)
		fileErr = lockFile.Close()
	}
	if wsRoot != nil {
		rootErr = wsRoot.Close()
	}
	return errors.Join(unlockErr, fileErr, rootErr)
}

// beginUse pins an active operation on g, refusing new uses once Close has
// been called. When verifyIdentity is true, it re-checks the locked directory
// inode outside g.mu while the active use keeps the descriptors pinned.
func (g *workspaceLifecycleGuard) beginUse(root *workspaceRoot, workspaceID string, requireExclusive, verifyIdentity bool) (*workspaceGuardUse, error) {
	if g == nil {
		return nil, protocolError(contract.ErrorConflict, "missing Workspace lifecycle guard")
	}
	g.mu.Lock()
	if err := g.checkNewUseLocked(root, workspaceID, requireExclusive); err != nil {
		g.mu.Unlock()
		return nil, err
	}
	g.activeUses++
	use := &workspaceGuardUse{
		guard:       g,
		root:        root,
		workspaceID: workspaceID,
		active:      true,
	}
	g.mu.Unlock()

	if verifyIdentity {
		if err := use.verifyIdentity(root, workspaceID, requireExclusive); err != nil {
			_ = use.release()
			return nil, err
		}
	}
	return use, nil
}

func (u *workspaceGuardUse) release() error {
	if u == nil || u.guard == nil {
		return nil
	}
	g := u.guard
	g.mu.Lock()
	if !u.active {
		g.mu.Unlock()
		return nil
	}
	u.active = false
	g.activeUses--
	if !g.closing || g.activeUses != 0 || g.released {
		g.mu.Unlock()
		return nil
	}
	lockFile, wsRoot := g.detachHandlesLocked()
	g.mu.Unlock()
	return releaseWorkspaceLockHandles(lockFile, wsRoot)
}

// stillActiveFor checks an already-pinned active use in memory without I/O or
// lock waits, suitable for re-verifying inside a short SQLite write transaction.
func (u *workspaceGuardUse) stillActiveFor(root *workspaceRoot, workspaceID string, requireExclusive bool) error {
	if u == nil || u.guard == nil {
		return protocolError(contract.ErrorConflict, "missing Workspace lifecycle guard")
	}
	g := u.guard
	g.mu.Lock()
	defer g.mu.Unlock()
	if !u.active || g.activeUses <= 0 {
		return protocolError(contract.ErrorConflict, "Workspace lifecycle guard use is no longer active")
	}
	return g.checkActiveHandlesLocked(root, workspaceID, requireExclusive)
}

// verifyIdentity re-checks an already-pinned active use's locked directory
// inode without calling flock or holding g.mu across syscalls.
func (u *workspaceGuardUse) verifyIdentity(root *workspaceRoot, workspaceID string, requireExclusive bool) error {
	if u == nil || u.guard == nil {
		return protocolError(contract.ErrorConflict, "missing Workspace lifecycle guard")
	}
	g := u.guard
	g.mu.Lock()
	if !u.active || g.activeUses <= 0 {
		g.mu.Unlock()
		return protocolError(contract.ErrorConflict, "Workspace lifecycle guard use is no longer active")
	}
	if err := g.checkActiveHandlesLocked(root, workspaceID, requireExclusive); err != nil {
		g.mu.Unlock()
		return err
	}
	lockFile := g.lockFile
	wsInfo := g.wsInfo
	parentInfo := g.parentInfo
	rootDir := g.root.dir
	wsID := g.workspaceID
	g.mu.Unlock()

	held, err := lockFile.Stat()
	if err != nil || !workspacePrivateDirectory(held) || !os.SameFile(wsInfo, held) {
		return protocolError(contract.ErrorConflict, "Workspace directory identity changed while guard was held")
	}
	workspaces, workspacesInfo, err := openWorkspacePrivateSubdir(rootDir, "workspaces", false)
	if err != nil {
		return err
	}
	defer workspaces.Close()
	if !os.SameFile(parentInfo, workspacesInfo) || !workspaceSameEntry(workspaces, wsID, held) {
		return protocolError(contract.ErrorConflict, "Workspace directory identity changed while guard was held")
	}
	return nil
}

// verifyHeld checks that g still accepts new uses for root/workspaceID and
// that the locked directory inode has not changed, without calling flock.
func (g *workspaceLifecycleGuard) verifyHeld(root *workspaceRoot, workspaceID string, requireExclusive bool) error {
	use, err := g.beginUse(root, workspaceID, requireExclusive, true)
	if err != nil {
		return err
	}
	return use.release()
}

func (g *workspaceLifecycleGuard) checkNewUseLocked(root *workspaceRoot, workspaceID string, requireExclusive bool) error {
	if g.closing {
		return protocolError(contract.ErrorConflict, "Workspace lifecycle guard is closing")
	}
	return g.checkActiveHandlesLocked(root, workspaceID, requireExclusive)
}

func (g *workspaceLifecycleGuard) checkActiveHandlesLocked(root *workspaceRoot, workspaceID string, requireExclusive bool) error {
	if g.released || g.lockFile == nil || g.wsRoot == nil {
		return protocolError(contract.ErrorConflict, "Workspace lifecycle guard is no longer held")
	}
	if root == nil || g.root == nil || g.root != root || g.root.store == nil || g.root.store != root.store {
		return protocolError(contract.ErrorConflict, "Workspace lifecycle guard belongs to a different Workspace root")
	}
	if g.workspaceID != workspaceID {
		return protocolError(contract.ErrorConflict, "Workspace lifecycle guard belongs to a different Workspace")
	}
	if requireExclusive {
		if g.mode != workspaceLockExclusive {
			return protocolError(contract.ErrorConflict, "operation requires an exclusive Workspace lifecycle guard")
		}
		return nil
	}
	if g.mode != workspaceLockShared && g.mode != workspaceLockExclusive {
		return protocolError(contract.ErrorConflict, "invalid Workspace lifecycle guard mode")
	}
	return nil
}

// openBlobStore binds a workspaceblob.Store directly to the exact locked
// Workspace directory inode while this active use keeps the flock pinned.
func (u *workspaceGuardUse) openBlobStore(format workspaceblob.ObjectFormat) (*workspaceblob.Store, error) {
	if u == nil || u.guard == nil {
		return nil, protocolError(contract.ErrorConflict, "missing Workspace lifecycle guard")
	}
	if err := u.verifyIdentity(u.root, u.workspaceID, false); err != nil {
		return nil, err
	}
	g := u.guard
	g.mu.Lock()
	if !u.active || g.released || g.root == nil || g.root.dir == nil {
		g.mu.Unlock()
		return nil, protocolError(contract.ErrorConflict, "Workspace lifecycle guard is no longer held")
	}
	rootDir := g.root.dir
	wsID := g.workspaceID
	expected := g.wsInfo
	g.mu.Unlock()
	store, err := workspaceblob.OpenAt(rootDir, wsID, format, expected)
	if err != nil {
		switch {
		case errors.Is(err, workspaceblob.ErrInvalid):
			return nil, protocolError(contract.ErrorInvalidRequest, "invalid Workspace blob store request")
		case errors.Is(err, workspaceblob.ErrIntegrity):
			return nil, protocolError(contract.ErrorConflict, "Workspace directory integrity check failed")
		case errors.Is(err, fs.ErrNotExist):
			return nil, protocolError(contract.ErrorNotFound, "Workspace directory does not exist")
		default:
			return nil, internalError(err, "open Workspace blob store")
		}
	}
	if err := u.stillActiveFor(u.root, u.workspaceID, false); err != nil {
		_ = store.Close()
		return nil, err
	}
	return store, nil
}

// withExclusiveWorkspaceGuard runs action only after acquiring and verifying an
// exclusive non-blocking lifecycle guard on workspaceID, keeping an active use
// pinned until action returns so even an early guard.Close inside action
// cannot release the exclusive flock prematurely. Failed acquisition never
// invokes action and never creates, adopts or deletes any object or unknown
// remnant. No real Workspace prune or removal path is wired here.
func (r *workspaceRoot) withExclusiveWorkspaceGuard(workspaceID string, action func(guard *workspaceLifecycleGuard) error) (err error) {
	if action == nil {
		return protocolError(contract.ErrorInvalidRequest, "exclusive Workspace action is required")
	}
	guard, err := r.acquireWorkspaceLifecycleGuard(workspaceID, workspaceLockExclusive)
	if err != nil {
		return err
	}
	use, err := guard.beginUse(r, workspaceID, true, true)
	if err != nil {
		return errors.Join(err, guard.Close())
	}
	defer func() {
		closeErr := guard.Close()
		releaseErr := use.release()
		err = errors.Join(err, closeErr, releaseErr)
	}()
	return action(guard)
}

type workspaceHeadState struct {
	WorkspaceID  string
	Owner        string
	ObjectFormat workspaceblob.ObjectFormat
	VersionID    string
	Revision     int64
	Tree         workspaceblob.Tree
}

type workspaceVersionRecord struct {
	WorkspaceID     string
	VersionID       string
	ParentVersionID string
	Tree            workspaceblob.Tree
	Writer          string
	CreatedAt       time.Time
}

type workspaceStagedFile struct {
	Name string
	Mode workspaceblob.TreeMode
	Body []byte
}

// workspaceGuardedPublishRequest describes one bounded internal version
// publication under an active Workspace lifecycle guard. When AttemptScope is
// non-nil, live Attempt authority is revalidated inside the commit transaction
// via write.decisionReads() so any revocation committed before the publish
// check refuses atomically before metadata or head updates.
// A nonempty IdempotencyKey identifies one publication within this Workspace
// and owner. The caller supplies it before the first call and keeps it and the
// original expected head revision on retries. After a rollback with no receipt,
// the original revision still gates a new publication. The caller must use a
// new key for a changed intent; a rolled-back key has no durable binding yet.
// An empty key retains the existing one-call publication behavior.
// The key grants no authority; the caller still supplies the authorized owner
// and writer and the resolved Attempt scope when required.
type workspaceGuardedPublishRequest struct {
	WorkspaceID          string
	Owner                string
	Writer               string
	IdempotencyKey       string
	ExpectedHeadRevision int64
	Files                []workspaceStagedFile
	AttemptScope         *AttemptCredentialScope
	Limits               workspaceblob.ConfirmationLimits
}

// workspaceVersionReceipt is returned only when the version metadata and head
// update committed durably in SQLite, together with the complete reference
// record for nonempty publications on the candidate schema. SettledReadback
// describes the legacy one-call settlement path. Keyed publications return the
// same durable result on success, settlement and replay, with SettledReadback false.
type workspaceVersionReceipt struct {
	WorkspaceID     string                     `json:"workspace_id"`
	VersionID       string                     `json:"version_id"`
	ParentVersionID string                     `json:"parent_version_id"`
	ObjectFormat    workspaceblob.ObjectFormat `json:"object_format"`
	Tree            workspaceblob.Tree         `json:"tree"`
	Writer          string                     `json:"writer"`
	HeadRevision    int64                      `json:"head_revision"`
	CreatedAt       time.Time                  `json:"created_at"`
	SettledReadback bool                       `json:"settled_readback,omitempty"`
}

func (request workspaceGuardedPublishRequest) validate() error {
	if !workspaceLifecycleIDPattern.MatchString(request.WorkspaceID) {
		return protocolError(contract.ErrorInvalidRequest, "invalid Workspace ID")
	}
	if !validWorkspaceText(request.Owner) || !validWorkspaceText(request.Writer) {
		return protocolError(contract.ErrorInvalidRequest, "Workspace owner and writer must contain between 1 and 255 bytes of UTF-8 without surrounding space")
	}
	if request.IdempotencyKey != "" && !validWorkspaceText(request.IdempotencyKey) {
		return protocolError(contract.ErrorInvalidRequest, "Workspace publication key must contain between 1 and 255 bytes of UTF-8 without surrounding space")
	}
	if request.ExpectedHeadRevision < 1 {
		return protocolError(contract.ErrorInvalidRequest, "Workspace expected head revision must be positive")
	}
	if request.Limits.Depth <= 0 || request.Limits.Objects <= 0 || request.Limits.Entries <= 0 ||
		request.Limits.RawBytes <= 0 || request.Limits.StoredBytes <= 0 {
		return protocolError(contract.ErrorInvalidRequest, "Workspace confirmation limits must be positive")
	}
	seen := make(map[string]bool, len(request.Files))
	for _, file := range request.Files {
		if file.Name == "" || file.Name == "." || file.Name == ".." || strings.ContainsAny(file.Name, "/\x00") || seen[file.Name] {
			return protocolError(contract.ErrorInvalidRequest, "invalid or duplicate staged Workspace file name")
		}
		if file.Mode != workspaceblob.File && file.Mode != workspaceblob.Executable {
			return protocolError(contract.ErrorInvalidRequest, "staged Workspace file mode must be regular or executable")
		}
		seen[file.Name] = true
	}
	return nil
}

// publishGuardedVersion stages and confirms a new Workspace version under an
// active lifecycle guard without holding SQLite's write lock, then commits the
// authority/head check and metadata update in one short SQLite transaction.
// One active use stays pinned across staged copy, commit, and uncertain-commit
// readback so concurrent Close cannot release the directory flock early.
// On failure, staged files and unknown remnants are neither adopted nor deleted.
func (r *workspaceRoot) publishGuardedVersion(ctx context.Context, guard *workspaceLifecycleGuard, request workspaceGuardedPublishRequest) (workspaceVersionReceipt, error) {
	if r == nil || r.store == nil || r.dir == nil || r.binding == "" {
		return workspaceVersionReceipt{}, protocolError(contract.ErrorConflict, "Workspace root is not open")
	}
	if err := request.validate(); err != nil {
		return workspaceVersionReceipt{}, err
	}
	use, err := guard.beginUse(r, request.WorkspaceID, false, true)
	if err != nil {
		return workspaceVersionReceipt{}, err
	}
	defer func() {
		_ = use.release()
	}()
	requestHash, err := request.publicationHash()
	if err != nil {
		return workspaceVersionReceipt{}, err
	}

	// Preflight read snapshot (bounded L1 read, no SQLite write lock).
	var head workspaceHeadState
	var original workspaceVersionReceipt
	var replayed, recordReferences bool
	if err := r.store.withReadSnapshot(ctx, nil, func(ctx context.Context, reads readModel) error {
		storedBinding, _, err := reads.workspaceRootBinding(ctx)
		if err != nil {
			return err
		}
		if storedBinding != r.binding {
			return protocolError(contract.ErrorConflict, "Workspace root binding does not match database")
		}
		var found bool
		head, found, err = reads.workspaceHeadState(ctx, request.WorkspaceID)
		if err != nil {
			return err
		}
		if !found {
			return protocolError(contract.ErrorNotFound, "Workspace was not found")
		}
		if head.Owner != request.Owner {
			return protocolError(contract.ErrorForbidden, "Workspace owner does not match")
		}
		if request.AttemptScope != nil {
			if err := reads.validateCredential(ctx, *request.AttemptScope); err != nil {
				return err
			}
		}
		recordReferences, err = reads.workspaceReferenceSchema(ctx)
		if err != nil {
			return err
		}
		if request.IdempotencyKey != "" {
			// Replay the original intent before comparing against the current head.
			original, replayed, err = reads.workspacePublication(ctx, request, requestHash, head.ObjectFormat)
			if err != nil || replayed {
				return err
			}
		}
		if head.Revision != request.ExpectedHeadRevision {
			return protocolError(contract.ErrorConflict, "Workspace head revision moved before staging")
		}
		return nil
	}); err != nil {
		return workspaceVersionReceipt{}, snapshotReadError(err, "read Workspace head for publication")
	}
	if replayed {
		return original, nil
	}

	// Stage objects and confirm tree durability under the pinned lifecycle
	// guard use, with no SQLite write lock held.
	limits := request.Limits
	if recordReferences && len(request.Files) != 0 {
		limits = boundedWorkspaceReferenceLimits(limits)
	}
	tree, refs, err := stageAndConfirmWorkspaceTree(r.store, use, head.ObjectFormat, request.Files, limits)
	if err != nil {
		return workspaceVersionReceipt{}, err
	}
	if err := r.store.reconfigurationCheckpoint("workspace_publish_confirmed"); err != nil {
		return workspaceVersionReceipt{}, err
	}
	// Re-verify locked directory identity before taking SQLite's write lock.
	if err := use.verifyIdentity(r, request.WorkspaceID, false); err != nil {
		return workspaceVersionReceipt{}, err
	}

	if !recordReferences {
		refs = nil
	}
	return r.commitGuardedVersion(ctx, use, request, requestHash, head, tree, refs, recordReferences)
}

func stageAndConfirmWorkspaceTree(store *Store, use *workspaceGuardUse, format workspaceblob.ObjectFormat, files []workspaceStagedFile, limits workspaceblob.ConfirmationLimits) (tree workspaceblob.Tree, reachable map[string]workspaceblob.ObjectRef, err error) {
	blobStore, err := use.openBlobStore(format)
	if err != nil {
		return workspaceblob.Tree{}, nil, err
	}
	defer func() {
		if closeErr := blobStore.Close(); closeErr != nil {
			reachable = nil
			err = errors.Join(err, internalError(closeErr, "close Workspace blob store"))
		}
	}()

	// A valid flat tree needs one root OID in addition to its distinct blob
	// OIDs: ConfirmTree refuses an OID shared by a tree and a blob. Refuse a
	// definite object count excess before staging anything, reserving that
	// root slot. Retain each file's reference for Put's individual verification.
	blobs := make([]workspaceblob.Blob, len(files))
	refs := make(map[string]workspaceblob.ObjectRef, len(files))
	for i, file := range files {
		blob := hashWorkspaceBlob(format, file.Body)
		blobs[i] = blob
		refs[blob.OID] = blob
		if len(refs) >= limits.Objects {
			return workspaceblob.Tree{}, nil, internalError(fmt.Errorf("%w: confirmation object or raw byte limit exceeded", workspaceblob.ErrInvalid), "confirm Workspace tree")
		}
	}

	entries := make([]workspaceblob.TreeEntry, 0, len(files))
	for i, file := range files {
		blob := blobs[i]
		if err := blobStore.Put(blob, bytes.NewReader(file.Body)); err != nil {
			return workspaceblob.Tree{}, nil, internalError(err, "stage Workspace blob")
		}
		entries = append(entries, workspaceblob.TreeEntry{
			Name: file.Name,
			Mode: file.Mode,
			OID:  blob.OID,
		})
	}
	if err := store.reconfigurationCheckpoint("workspace_publish_staging"); err != nil {
		return workspaceblob.Tree{}, nil, err
	}
	tree, err = blobStore.PutTree(entries, refs)
	if err != nil {
		return workspaceblob.Tree{}, nil, internalError(err, "stage Workspace tree")
	}
	reachable, err = blobStore.ConfirmTreeReferences(tree, refs, limits)
	if err != nil {
		return workspaceblob.Tree{}, nil, internalError(err, "confirm Workspace tree")
	}
	return tree, reachable, nil
}

// commitGuardedVersion serializes the commit-time revocation/head check and
// metadata commit in one short SQLite write transaction. It never waits on a
// filesystem lifecycle lock inside the transaction, keeps the caller's active
// use pinned across commit and uncertain-commit readback, and distinguishes a
// pre-commit refusal from a committed-but-lost-reply outcome via bounded
// readback. refs must be the exact output of confirmation of tree under this
// pinned use (nil for the recognized old schema).
func (r *workspaceRoot) commitGuardedVersion(ctx context.Context, use *workspaceGuardUse, request workspaceGuardedPublishRequest, requestHash string, expectedHead workspaceHeadState, tree workspaceblob.Tree, refs map[string]workspaceblob.ObjectRef, recordReferences bool) (workspaceVersionReceipt, error) {
	versionID := newID("workspace_version")
	var referenceData []byte
	if recordReferences && tree.Size > 0 {
		record := workspaceNonemptyReferenceRecord{
			WorkspaceID: request.WorkspaceID, VersionID: versionID, RootBinding: r.binding,
			ObjectFormat: expectedHead.ObjectFormat, Tree: tree, ChildCount: len(refs), References: refs,
		}
		var err error
		referenceData, err = record.encode()
		if err != nil {
			return workspaceVersionReceipt{}, err
		}
	}
	write, err := r.store.beginWriteTransaction(ctx, nil)
	if err != nil {
		return workspaceVersionReceipt{}, internalError(err, "begin Workspace version publication")
	}
	defer write.rollback()

	if err := use.stillActiveFor(r, request.WorkspaceID, false); err != nil {
		return workspaceVersionReceipt{}, err
	}
	reads := write.decisionReads()
	storedBinding, _, err := reads.workspaceRootBinding(write.ctx)
	if err != nil {
		return workspaceVersionReceipt{}, internalError(err, "read Workspace root binding")
	}
	if storedBinding != r.binding {
		return workspaceVersionReceipt{}, protocolError(contract.ErrorConflict, "Workspace root binding changed before publication")
	}
	currentHead, found, err := reads.workspaceHeadState(write.ctx, request.WorkspaceID)
	if err != nil {
		return workspaceVersionReceipt{}, internalError(err, "read Workspace head")
	}
	if !found {
		return workspaceVersionReceipt{}, protocolError(contract.ErrorNotFound, "Workspace was removed before publication")
	}
	if currentHead.Owner != request.Owner {
		return workspaceVersionReceipt{}, protocolError(contract.ErrorForbidden, "Workspace owner changed before publication")
	}
	if currentHead.ObjectFormat != expectedHead.ObjectFormat {
		return workspaceVersionReceipt{}, protocolError(contract.ErrorConflict, "Workspace object format changed before publication")
	}
	if request.AttemptScope != nil {
		if err := reads.validateCredential(write.ctx, *request.AttemptScope); err != nil {
			return workspaceVersionReceipt{}, err
		}
	}
	supported, err := reads.workspaceReferenceSchema(write.ctx)
	if err != nil {
		return workspaceVersionReceipt{}, err
	}
	if supported != recordReferences {
		return workspaceVersionReceipt{}, protocolError(contract.ErrorConflict, "Workspace reference schema changed before publication")
	}
	if request.IdempotencyKey != "" {
		// A concurrent caller may have committed this key while we staged the
		// tree. Resolve it under the write fence before testing the moving head.
		original, found, err := reads.workspacePublication(write.ctx, request, requestHash, currentHead.ObjectFormat)
		if err != nil {
			return workspaceVersionReceipt{}, err
		}
		if found {
			if recordReferences && tree.Size > 0 && (original.Tree != tree || original.ParentVersionID != expectedHead.VersionID) {
				return workspaceVersionReceipt{}, protocolError(contract.ErrorConflict, "Workspace publication receipt does not match confirmation")
			}
			if err := checkWorkspacePublicationReferences(write.ctx, reads, original, r.binding, refs); err != nil {
				return workspaceVersionReceipt{}, err
			}
			return original, nil
		}
	}
	if currentHead.VersionID != expectedHead.VersionID || currentHead.Revision != request.ExpectedHeadRevision {
		return workspaceVersionReceipt{}, protocolError(contract.ErrorConflict, "Workspace head moved before publication")
	}

	now := write.at.UnixNano()
	newRevision := request.ExpectedHeadRevision + 1
	versionStatement := `INSERT INTO workspace_versions(
		workspace_id, version_id, parent_version_id, tree_oid, tree_sha256, tree_bytes, writer, created_ns)
		VALUES(?, ?, ?, ?, ?, ?, ?, ?)`
	versionArguments := []any{request.WorkspaceID, versionID, currentHead.VersionID, tree.OID, tree.SHA256, tree.Size, request.Writer, now}
	if referenceData != nil {
		versionStatement = `INSERT INTO workspace_versions(
			workspace_id, version_id, parent_version_id, tree_oid, tree_sha256, tree_bytes, writer, created_ns, verified_nonempty_references)
			VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?)`
		versionArguments = append(versionArguments, referenceData)
	}
	if _, err := write.tx.ExecContext(write.ctx, versionStatement, versionArguments...); err != nil {
		return workspaceVersionReceipt{}, internalError(err, "store Workspace version")
	}
	result, err := write.tx.ExecContext(write.ctx, `UPDATE workspace_refs
		SET version_id=?, revision=?, updated_ns=?
		WHERE workspace_id=? AND name=? AND version_id=? AND revision=?`,
		versionID, newRevision, now, request.WorkspaceID, workspaceHeadRef, currentHead.VersionID, currentHead.Revision)
	if err != nil {
		return workspaceVersionReceipt{}, internalError(err, "update Workspace head")
	}
	updated, err := result.RowsAffected()
	if err != nil {
		return workspaceVersionReceipt{}, internalError(err, "check Workspace head update")
	}
	if updated != 1 {
		return workspaceVersionReceipt{}, protocolError(contract.ErrorConflict, "Workspace head changed during publication")
	}
	if request.IdempotencyKey != "" {
		if _, err := write.tx.ExecContext(write.ctx, `INSERT INTO workspace_publish_receipts(
			workspace_id, owner, idempotency_key, request_hash, version_id, head_revision, object_format)
			VALUES(?, ?, ?, ?, ?, ?, ?)`, request.WorkspaceID, request.Owner, request.IdempotencyKey,
			requestHash, versionID, newRevision, currentHead.ObjectFormat); err != nil {
			return workspaceVersionReceipt{}, internalError(err, "store Workspace publication receipt")
		}
	}
	if err := r.store.reconfigurationCheckpoint("workspace_publish_recorded"); err != nil {
		return workspaceVersionReceipt{}, err
	}

	commitErr := write.commit()
	if commitErr == nil {
		commitErr = r.store.reconfigurationCheckpoint("workspace_publish_committed")
	}
	if commitErr == nil {
		return workspaceVersionReceipt{
			WorkspaceID:     request.WorkspaceID,
			VersionID:       versionID,
			ParentVersionID: currentHead.VersionID,
			ObjectFormat:    currentHead.ObjectFormat,
			Tree:            tree,
			Writer:          request.Writer,
			HeadRevision:    newRevision,
			CreatedAt:       write.at,
		}, nil
	}

	_ = write.rollback()
	if request.IdempotencyKey != "" {
		return r.settleWorkspacePublication(ctx, request, requestHash, currentHead, tree, refs, commitErr)
	}
	// Commit may have succeeded before the reply or context failed. Read back
	// this exact unique versionID through the bounded read pool.
	var committed workspaceVersionRecord
	var committedFound bool
	readErr := r.store.withReadSnapshot(context.WithoutCancel(ctx), nil, func(ctx context.Context, reads readModel) error {
		var err error
		committed, committedFound, err = reads.workspaceVersionRecord(ctx, request.WorkspaceID, versionID)
		if err != nil || !committedFound {
			return err
		}
		return checkWorkspacePublicationReferences(ctx, reads, workspaceVersionReceipt{
			WorkspaceID: committed.WorkspaceID, VersionID: committed.VersionID, Tree: committed.Tree,
			ObjectFormat: currentHead.ObjectFormat,
		}, r.binding, refs)
	})
	if readErr == nil && committedFound &&
		committed.ParentVersionID == currentHead.VersionID &&
		committed.Tree == tree &&
		committed.Writer == request.Writer {
		return workspaceVersionReceipt{
			WorkspaceID:     committed.WorkspaceID,
			VersionID:       committed.VersionID,
			ParentVersionID: committed.ParentVersionID,
			ObjectFormat:    currentHead.ObjectFormat,
			Tree:            committed.Tree,
			Writer:          committed.Writer,
			HeadRevision:    newRevision,
			CreatedAt:       committed.CreatedAt,
			SettledReadback: true,
		}, nil
	}
	return workspaceVersionReceipt{}, &Error{
		Code:    contract.ErrorUnavailable,
		Message: "Workspace version publication outcome is unknown; inspect head before retrying",
		Cause:   errors.Join(commitErr, readErr),
		Details: map[string]any{"reason": "workspace_publish_outcome_unknown"},
	}
}

func (r *databaseReads) workspaceHeadState(ctx context.Context, workspaceID string) (workspaceHeadState, bool, error) {
	var state workspaceHeadState
	var format string
	err := r.q.QueryRowContext(ctx, `SELECT w.workspace_id, w.owner, w.object_format,
		r.version_id, r.revision, v.tree_oid, v.tree_sha256, v.tree_bytes
		FROM workspaces w
		JOIN workspace_refs r ON r.workspace_id=w.workspace_id AND r.name=?
		JOIN workspace_versions v ON v.workspace_id=r.workspace_id AND v.version_id=r.version_id
		WHERE w.workspace_id=?`, workspaceHeadRef, workspaceID).
		Scan(&state.WorkspaceID, &state.Owner, &format, &state.VersionID, &state.Revision,
			&state.Tree.OID, &state.Tree.SHA256, &state.Tree.Size)
	if errors.Is(err, sql.ErrNoRows) {
		return workspaceHeadState{}, false, nil
	}
	if err != nil {
		return workspaceHeadState{}, false, internalError(err, "read Workspace head state")
	}
	state.ObjectFormat = workspaceblob.ObjectFormat(format)
	if (state.ObjectFormat != workspaceblob.SHA1 && state.ObjectFormat != workspaceblob.SHA256) || state.Revision < 1 {
		return workspaceHeadState{}, false, protocolError(contract.ErrorConflict, "corrupt Workspace head metadata")
	}
	return state, true, nil
}

func (r *databaseReads) workspaceVersionRecord(ctx context.Context, workspaceID, versionID string) (workspaceVersionRecord, bool, error) {
	var record workspaceVersionRecord
	var parent sql.NullString
	var createdNS int64
	err := r.q.QueryRowContext(ctx, `SELECT workspace_id, version_id, parent_version_id,
		tree_oid, tree_sha256, tree_bytes, writer, created_ns
		FROM workspace_versions
		WHERE workspace_id=? AND version_id=?`, workspaceID, versionID).
		Scan(&record.WorkspaceID, &record.VersionID, &parent,
			&record.Tree.OID, &record.Tree.SHA256, &record.Tree.Size, &record.Writer, &createdNS)
	if errors.Is(err, sql.ErrNoRows) {
		return workspaceVersionRecord{}, false, nil
	}
	if err != nil {
		return workspaceVersionRecord{}, false, internalError(err, "read Workspace version record")
	}
	record.ParentVersionID = parent.String
	record.CreatedAt = time.Unix(0, createdNS).UTC()
	return record, true, nil
}

func openWorkspacePrivateSubdir(parent *os.Root, name string, missingIsNotFound bool) (*os.Root, os.FileInfo, error) {
	before, err := parent.Lstat(name)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) && missingIsNotFound {
			return nil, nil, protocolError(contract.ErrorNotFound, "Workspace directory does not exist")
		}
		if errors.Is(err, fs.ErrNotExist) {
			return nil, nil, protocolError(contract.ErrorConflict, "Workspace storage directory is missing")
		}
		return nil, nil, internalError(err, "inspect Workspace directory")
	}
	if !workspacePrivateDirectory(before) {
		return nil, nil, protocolError(contract.ErrorConflict, "Workspace directory must be private to its owner")
	}
	sub, err := parent.OpenRoot(name)
	if err != nil {
		return nil, nil, internalError(err, "open Workspace directory")
	}
	held, err := sub.Stat(".")
	if err != nil || !workspacePrivateDirectory(held) || !os.SameFile(before, held) || !workspaceSameEntry(parent, name, held) {
		_ = sub.Close()
		return nil, nil, protocolError(contract.ErrorConflict, "Workspace directory identity changed")
	}
	return sub, held, nil
}

func flockNonBlocking(fd, how int) error {
	for {
		err := unix.Flock(fd, how)
		if !errors.Is(err, unix.EINTR) {
			return err
		}
	}
}

func validWorkspaceText(value string) bool {
	return value != "" && value == strings.TrimSpace(value) && len(value) <= 255 && utf8.ValidString(value)
}

func hashWorkspaceBlob(format workspaceblob.ObjectFormat, body []byte) workspaceblob.Blob {
	header := []byte("blob " + strconv.FormatInt(int64(len(body)), 10) + "\x00")
	contentSum := sha256.Sum256(body)
	var oid string
	if format == workspaceblob.SHA1 {
		h := sha1.New()
		h.Write(header)
		h.Write(body)
		oid = hex.EncodeToString(h.Sum(nil))
	} else {
		h := sha256.New()
		h.Write(header)
		h.Write(body)
		oid = hex.EncodeToString(h.Sum(nil))
	}
	return workspaceblob.Blob{
		OID:    oid,
		SHA256: hex.EncodeToString(contentSum[:]),
		Size:   int64(len(body)),
	}
}
