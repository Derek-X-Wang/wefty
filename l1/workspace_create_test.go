package l1

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/Derek-X-Wang/wefty/contract"
	"github.com/Derek-X-Wang/wefty/internal/durable"
	"github.com/Derek-X-Wang/wefty/internal/upgradestate"
	"github.com/Derek-X-Wang/wefty/l1/internal/workspaceblob"
)

type workspaceFixture struct {
	store    *Store
	root     *workspaceRoot
	database string
	path     string
}

// openWorkspaceStore opens a database and, as no product code does yet,
// installs the Workspace schema in it.
func openWorkspaceStore(t *testing.T, database string) *Store {
	t.Helper()
	store, err := openTestStore(t, database, StoreOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })
	if _, err := store.db.ExecContext(t.Context(), workspaceSchema); err != nil {
		t.Fatal(err)
	}
	return store
}

func newWorkspaceFixture(t *testing.T) *workspaceFixture {
	t.Helper()
	f := &workspaceFixture{
		database: filepath.Join(t.TempDir(), "l1.sqlite"),
		path:     filepath.Join(t.TempDir(), "workspace-root"),
	}
	f.store = openWorkspaceStore(t, f.database)
	root, err := f.store.openWorkspaceRoot(t.Context(), f.path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { root.Close() })
	f.root = root
	return f
}

// check counts published Workspaces, with exactly one version, head and receipt
// each, and Workspace directories, which also include unpublished ones.
func (f *workspaceFixture) check(t *testing.T, published, directories int) {
	t.Helper()
	for _, table := range []string{"workspaces", "workspace_versions", "workspace_refs", "workspace_create_receipts"} {
		var count int
		if err := f.store.db.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM "+table).Scan(&count); err != nil {
			t.Fatal(err)
		}
		if count != published {
			t.Errorf("%s has %d rows, want %d", table, count, published)
		}
	}
	var complete int
	if err := f.store.db.QueryRowContext(t.Context(), `SELECT COUNT(*) FROM workspace_versions WHERE verified_empty_root_binding=?`, f.root.binding).Scan(&complete); err != nil {
		t.Fatal(err)
	}
	if complete != published {
		t.Errorf("verified-empty versions = %d, want %d", complete, published)
	}
	entries, err := os.ReadDir(filepath.Join(f.path, "workspaces"))
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != directories {
		t.Errorf("found %d Workspace directories, want %d", len(entries), directories)
	}
}

func workspaceRequest() workspaceCreateRequest {
	return workspaceCreateRequest{Owner: "owner-a", IdempotencyKey: "key", Name: "notes", ObjectFormat: workspaceblob.SHA256}
}

func TestCreateEmptyWorkspaceReplaysTheOriginal(t *testing.T) {
	f := newWorkspaceFixture(t)
	request := workspaceRequest()
	created, replayed, err := f.root.createEmpty(t.Context(), request)
	if err != nil || replayed {
		t.Fatalf("create = %+v, %t, %v", created, replayed, err)
	}
	f.check(t, 1, 1)
	var owner, name, format, versionID, oid, digest, writer string
	var parent sql.NullString
	var size, revision int64
	if err := f.store.db.QueryRowContext(t.Context(), `SELECT w.owner, w.name, w.object_format, r.version_id, r.revision,
		v.parent_version_id, v.tree_oid, v.tree_sha256, v.tree_bytes, v.writer
		FROM workspaces w JOIN workspace_refs r ON r.workspace_id=w.workspace_id AND r.name='head'
		JOIN workspace_versions v ON v.workspace_id=r.workspace_id AND v.version_id=r.version_id
		WHERE w.workspace_id=?`, created.WorkspaceID).
		Scan(&owner, &name, &format, &versionID, &revision, &parent, &oid, &digest, &size, &writer); err != nil {
		t.Fatal(err)
	}
	if owner != request.Owner || writer != request.Owner || name != request.Name || format != "sha256" ||
		versionID != created.VersionID || revision != 1 || created.HeadRevision != 1 || parent.Valid ||
		(workspaceblob.Tree{OID: oid, SHA256: digest, Size: size}) != created.Tree {
		t.Fatalf("stored Workspace does not match %+v", created)
	}
	files, err := workspaceblob.Open(f.path, created.WorkspaceID, workspaceblob.SHA256)
	if err != nil {
		t.Fatal(err)
	}
	defer files.Close()
	if entries, err := files.GetTree(created.Tree); err != nil || len(entries) != 0 {
		t.Fatalf("first version = %v, %v", entries, err)
	}

	// The receipt is the original result, even after the head has moved.
	if _, err := f.store.db.ExecContext(t.Context(), `UPDATE workspace_refs SET revision=2`); err != nil {
		t.Fatal(err)
	}
	if again, replayed, err := f.root.createEmpty(t.Context(), request); err != nil || !replayed || again != created {
		t.Fatalf("replay = %+v, %t, %v; want %+v", again, replayed, err, created)
	}
	for _, change := range []func(*workspaceCreateRequest){
		func(r *workspaceCreateRequest) { r.Name = "other" },
		func(r *workspaceCreateRequest) { r.ObjectFormat = workspaceblob.SHA1 },
	} {
		changed := request
		change(&changed)
		if _, _, err := f.root.createEmpty(t.Context(), changed); errorCode(err) != contract.ErrorIdempotencyConflict {
			t.Fatalf("changed request with a used key = %v", err)
		}
	}
	for _, change := range []func(*workspaceCreateRequest){
		func(r *workspaceCreateRequest) { r.Owner = "" },
		func(r *workspaceCreateRequest) { r.IdempotencyKey = " key" },
		func(r *workspaceCreateRequest) { r.Name = "bad\xff" },
		func(r *workspaceCreateRequest) { r.ObjectFormat = "" },
	} {
		invalid := request
		change(&invalid)
		if _, _, err := f.root.createEmpty(t.Context(), invalid); errorCode(err) != contract.ErrorInvalidRequest {
			t.Fatalf("invalid request %+v = %v", invalid, err)
		}
	}
	f.check(t, 1, 1)

	// The same key belongs to each owner separately.
	other := request
	other.Owner = "owner-b"
	if second, replayed, err := f.root.createEmpty(t.Context(), other); err != nil || replayed || second.WorkspaceID == created.WorkspaceID {
		t.Fatalf("other owner = %+v, %t, %v", second, replayed, err)
	}
	f.check(t, 2, 2)
}

func TestCreateEmptyWorkspaceFailsAtomically(t *testing.T) {
	for _, checkpoint := range []string{"workspace_create_prepared", "workspace_create_recorded"} {
		t.Run(checkpoint, func(t *testing.T) {
			f := newWorkspaceFixture(t)
			injected := errors.New("injected creation failure")
			f.store.reconfigurationHook = func(point string) error {
				if point == checkpoint {
					return injected
				}
				return nil
			}
			if _, _, err := f.root.createEmpty(t.Context(), workspaceRequest()); !errors.Is(err, injected) {
				t.Fatalf("create = %v, want the injected failure", err)
			}
			f.check(t, 0, 1)
			f.store.reconfigurationHook = nil
			if _, replayed, err := f.root.createEmpty(t.Context(), workspaceRequest()); err != nil || replayed {
				t.Fatalf("retry = %t, %v", replayed, err)
			}
			// The failed call's directory stays: creation deletes nothing.
			f.check(t, 1, 2)
		})
	}
}

func TestCreateEmptyWorkspaceSettlesAnUnclearCommit(t *testing.T) {
	unclear := errors.New("injected unclear commit")

	t.Run("committed", func(t *testing.T) {
		f := newWorkspaceFixture(t)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		f.store.reconfigurationHook = func(point string) error {
			if point != "workspace_create_committed" {
				return nil
			}
			cancel()
			return unclear
		}
		created, replayed, err := f.root.createEmpty(ctx, workspaceRequest())
		if err != nil || replayed || created.WorkspaceID == "" {
			t.Fatalf("settled create = %+v, %t, %v", created, replayed, err)
		}
		f.check(t, 1, 1)
	})

	t.Run("not committed", func(t *testing.T) {
		f := newWorkspaceFixture(t)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		f.store.reconfigurationHook = func(point string) error {
			if point == "workspace_create_recorded" {
				cancel()
			}
			return nil
		}
		if _, _, err := f.root.createEmpty(ctx, workspaceRequest()); errorCode(err) != contract.ErrorUnavailable {
			t.Fatalf("canceled commit = %v, want an unknown outcome", err)
		}
		f.check(t, 0, 1)
		f.store.reconfigurationHook = nil
		if _, replayed, err := f.root.createEmpty(t.Context(), workspaceRequest()); err != nil || replayed {
			t.Fatalf("retry = %t, %v", replayed, err)
		}
		f.check(t, 1, 2)
	})

	t.Run("committed but unreadable", func(t *testing.T) {
		f := newWorkspaceFixture(t)
		var held []*sql.Conn
		release := func() {
			for _, conn := range held {
				conn.Close()
			}
			held = nil
		}
		defer release()
		f.store.reconfigurationHook = func(point string) error {
			if point != "workspace_create_committed" {
				return nil
			}
			for range readSnapshotLimit {
				conn, err := f.store.readDB.Conn(t.Context())
				if err != nil {
					t.Fatal(err)
				}
				held = append(held, conn)
			}
			return unclear
		}
		if _, _, err := f.root.createEmpty(t.Context(), workspaceRequest()); errorCode(err) != contract.ErrorUnavailable || !errors.Is(err, unclear) {
			t.Fatalf("create without readback = %v, want an unknown outcome", err)
		}
		release()
		f.store.reconfigurationHook = nil
		if created, replayed, err := f.root.createEmpty(t.Context(), workspaceRequest()); err != nil || !replayed || created.WorkspaceID == "" {
			t.Fatalf("retry = %+v, %t, %v; want the committed original", created, replayed, err)
		}
		f.check(t, 1, 1)
	})
}

func TestCreateEmptyWorkspaceHasOneWinnerPerKey(t *testing.T) {
	f := newWorkspaceFixture(t)
	const callers = 4
	var prepared, wait sync.WaitGroup
	prepared.Add(callers)
	// Every caller passes the first receipt check before any of them publishes.
	f.store.reconfigurationHook = func(point string) error {
		if point == "workspace_create_prepared" {
			prepared.Done()
			prepared.Wait()
		}
		return nil
	}
	results := make([]workspaceCreation, callers)
	replays := make([]bool, callers)
	failures := make([]error, callers)
	for index := range callers {
		wait.Go(func() {
			results[index], replays[index], failures[index] = f.root.createEmpty(t.Context(), workspaceRequest())
		})
	}
	wait.Wait()
	winners := 0
	for index := range callers {
		if failures[index] != nil || results[index] != results[0] {
			t.Fatalf("caller %d = %+v, %v; want %+v", index, results[index], failures[index], results[0])
		}
		if !replays[index] {
			winners++
		}
	}
	if winners != 1 {
		t.Fatalf("%d callers created the Workspace, want one", winners)
	}
	f.check(t, 1, callers)
}

func TestWorkspaceRootSyncsItsResolvedParentBeforeClaim(t *testing.T) {
	for _, kind := range []string{"direct", "ancestor symlink", "final symlink"} {
		t.Run(kind, func(t *testing.T) {
			store := openWorkspaceStore(t, filepath.Join(t.TempDir(), "l1.sqlite"))
			parent := t.TempDir()
			target := filepath.Join(parent, "workspace-root")
			path := target
			switch kind {
			case "ancestor symlink":
				alias := filepath.Join(t.TempDir(), "alias")
				if err := os.Symlink(parent, alias); err != nil {
					t.Fatal(err)
				}
				path = filepath.Join(alias, "workspace-root")
			case "final symlink":
				if err := os.Mkdir(target, 0o700); err != nil {
					t.Fatal(err)
				}
				path = filepath.Join(t.TempDir(), "alias")
				if err := os.Symlink(target, path); err != nil {
					t.Fatal(err)
				}
			}
			parentInfo, err := os.Stat(parent)
			if err != nil {
				t.Fatal(err)
			}
			injected := errors.New("injected Workspace root parent sync failure")
			syncs := 0
			previous := syncWorkspaceRootParent
			syncWorkspaceRootParent = func(dir *os.Root) error {
				info, err := dir.Stat(".")
				if err != nil || !os.SameFile(info, parentInfo) {
					t.Fatalf("sync parent %q = %v, %v; want directory %q", dir.Name(), info, err, parent)
				}
				if entries, err := os.ReadDir(target); err != nil || len(entries) != 0 {
					t.Fatalf("root before parent sync holds %v, %v; want no claim yet", entries, err)
				}
				syncs++
				if syncs == 1 {
					return injected
				}
				return previous(dir)
			}
			t.Cleanup(func() { syncWorkspaceRootParent = previous })

			root, err := store.openWorkspaceRoot(t.Context(), path)
			if root != nil {
				root.Close()
				t.Fatal("parent sync failure returned a Workspace root")
			}
			if !errors.Is(err, injected) {
				t.Fatalf("root open = %v, want the parent sync failure", err)
			}
			var bindings int
			if err := store.db.QueryRowContext(t.Context(), `SELECT COUNT(*) FROM workspace_root_binding`).Scan(&bindings); err != nil || bindings != 0 {
				t.Fatalf("after parent sync failure: %d bindings, %v; want none", bindings, err)
			}
			if entries, err := os.ReadDir(target); err != nil || len(entries) != 0 {
				t.Fatalf("after parent sync failure root holds %v, %v; want no claim", entries, err)
			}

			// Retry in the same process, where MkdirAll has already memoized a sync.
			root, err = store.openWorkspaceRoot(t.Context(), path)
			if err != nil {
				t.Fatalf("retry root open: %v", err)
			}
			defer root.Close()
			if err := store.db.QueryRowContext(t.Context(), `SELECT COUNT(*) FROM workspace_root_binding`).Scan(&bindings); err != nil || bindings != 1 {
				t.Fatalf("after retry: %d bindings, %v; want one", bindings, err)
			}
			// Both the supplied and resolved paths can reopen the bound root.
			for _, reopenPath := range []string{path, target} {
				reopened, err := store.openWorkspaceRoot(t.Context(), reopenPath)
				if err != nil {
					t.Fatalf("reopen %q: %v", reopenPath, err)
				}
				reopened.Close()
			}
			if syncs != 2 {
				t.Fatalf("parent synced %d times; want one attempt and one retry", syncs)
			}
		})
	}
}

func TestOpenExistingWorkspaceRoot(t *testing.T) {
	refuse := func(t *testing.T, store *Store, path string, want contract.ErrorCode) {
		t.Helper()
		root, err := store.openExistingWorkspaceRoot(t.Context(), path)
		if root != nil {
			root.Close()
			t.Fatal("refusal returned a usable Workspace root")
		}
		if err == nil || errorCode(err) != want {
			t.Fatalf("openExistingWorkspaceRoot = %v; want %s", err, want)
		}
	}

	t.Run("bound", func(t *testing.T) {
		f := newWorkspaceFixture(t)
		marker := filepath.Join(f.path, workspaceRootMarker)
		before, err := os.Lstat(marker)
		if err != nil {
			t.Fatal(err)
		}
		var createdNS int64
		if err := f.store.db.QueryRowContext(t.Context(), `SELECT created_ns FROM workspace_root_binding`).Scan(&createdNS); err != nil {
			t.Fatal(err)
		}

		root, err := f.store.openExistingWorkspaceRoot(t.Context(), f.path)
		if err != nil {
			t.Fatal(err)
		}
		defer root.Close()
		if root.store != f.store || root.binding != f.root.binding {
			t.Fatal("reopened root has a different binding")
		}
		assertWorkspaceBinding(t, f.store, f.root.binding)
		var afterNS int64
		if err := f.store.db.QueryRowContext(t.Context(), `SELECT created_ns FROM workspace_root_binding`).Scan(&afterNS); err != nil || afterNS != createdNS {
			t.Fatalf("binding creation time changed: %d, %v", afterNS, err)
		}
		if after, err := os.Lstat(marker); err != nil || !os.SameFile(before, after) || !before.ModTime().Equal(after.ModTime()) {
			t.Fatalf("marker changed: %v, %v", after, err)
		}
		if payload, err := os.ReadFile(marker); err != nil || string(payload) != f.root.binding {
			t.Fatalf("marker bytes changed: %q, %v", payload, err)
		}
		f.check(t, 0, 0)
	})

	t.Run("unbound", func(t *testing.T) {
		store, _, path, binding := unboundWorkspaceClaim(t)
		missing := filepath.Join(t.TempDir(), "missing")
		refuse(t, store, missing, contract.ErrorConflict)
		if _, err := os.Lstat(missing); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("unbound open touched missing root: %v", err)
		}
		refuse(t, store, path, contract.ErrorConflict)
		if entries, err := os.ReadDir(path); err != nil || len(entries) != 0 {
			t.Fatalf("unbound open touched empty root: %v, %v", entries, err)
		}
		// Even a matching marker left by an interrupted claim is insufficient.
		marker := filepath.Join(path, workspaceRootMarker)
		if err := os.WriteFile(marker, []byte(binding), 0o600); err != nil {
			t.Fatal(err)
		}
		refuse(t, store, path, contract.ErrorConflict)
		assertWorkspaceBinding(t, store, "")
		if entries, err := os.ReadDir(path); err != nil || len(entries) != 1 || entries[0].Name() != workspaceRootMarker {
			t.Fatalf("unbound open changed marker-only root: %v, %v", entries, err)
		}
		if payload, err := os.ReadFile(marker); err != nil || string(payload) != binding {
			t.Fatalf("unbound open changed marker bytes: %q, %v", payload, err)
		}
	})

	t.Run("mismatch", func(t *testing.T) {
		f := newWorkspaceFixture(t)
		other := t.TempDir()
		refuse(t, f.store, other, contract.ErrorConflict)
		if entries, err := os.ReadDir(other); err != nil || len(entries) != 0 {
			t.Fatalf("mismatched open touched other root: %v, %v", entries, err)
		}
		missing := filepath.Join(other, "missing")
		refuse(t, f.store, missing, contract.ErrorInternal)
		if _, err := os.Lstat(missing); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("bound open touched missing root: %v", err)
		}
		marker := filepath.Join(f.path, workspaceRootMarker)
		wrong := []byte(f.root.binding)
		wrong[0] = 'x'
		if err := os.WriteFile(marker, wrong, 0o600); err != nil {
			t.Fatal(err)
		}
		refuse(t, f.store, f.path, contract.ErrorConflict)
		assertWorkspaceBinding(t, f.store, f.root.binding)
		if payload, err := os.ReadFile(marker); err != nil || string(payload) != string(wrong) {
			t.Fatalf("mismatched open changed marker: %q, %v", payload, err)
		}
		f.check(t, 0, 0)
	})
}

func TestWorkspaceRootBelongsToOneDatabase(t *testing.T) {
	refuse := func(t *testing.T, store *Store, path string) {
		t.Helper()
		root, err := store.openWorkspaceRoot(t.Context(), path)
		if err == nil {
			root.Close()
		}
		if errorCode(err) != contract.ErrorConflict {
			t.Fatalf("openWorkspaceRoot(%s) = %v, want a conflict", path, err)
		}
	}

	t.Run("bound", func(t *testing.T) {
		f := newWorkspaceFixture(t)
		created, _, err := f.root.createEmpty(t.Context(), workspaceRequest())
		if err != nil {
			t.Fatal(err)
		}
		marker, err := os.ReadFile(filepath.Join(f.path, workspaceRootMarker))
		if err != nil {
			t.Fatal(err)
		}
		sibling := openWorkspaceStore(t, filepath.Join(filepath.Dir(f.database), "sibling.sqlite"))
		refuse(t, sibling, f.path)

		// A copy holds the binding row too, but not at the bound path.
		copied := filepath.Join(t.TempDir(), "l1.sqlite")
		if err := upgradestate.Snapshot(t.Context(), f.database, copied); err != nil {
			t.Fatal(err)
		}
		preflight, err := openTestStore(t, copied, StoreOptions{})
		if err != nil {
			t.Fatal(err)
		}
		defer preflight.Close()
		refuse(t, preflight, f.path)

		// One database has one root, and a second is not marked.
		second := t.TempDir()
		refuse(t, f.store, second)
		if entries, err := os.ReadDir(second); err != nil || len(entries) != 0 {
			t.Fatalf("refused root holds %v, %v", entries, err)
		}

		if after, err := os.ReadFile(filepath.Join(f.path, workspaceRootMarker)); err != nil || string(after) != string(marker) {
			t.Fatalf("refusals changed the marker: %q, %v", after, err)
		}
		f.check(t, 1, 1)
		reopened, err := f.store.openWorkspaceRoot(t.Context(), f.path)
		if err != nil {
			t.Fatal(err)
		}
		defer reopened.Close()
		if again, replayed, err := reopened.createEmpty(t.Context(), workspaceRequest()); err != nil || !replayed || again != created {
			t.Fatalf("replay after reopening = %+v, %t, %v", again, replayed, err)
		}

		// A database that lost its row must not adopt a root with Workspaces.
		if _, err := f.store.db.ExecContext(t.Context(), `DELETE FROM workspace_root_binding`); err != nil {
			t.Fatal(err)
		}
		refuse(t, f.store, f.path)
	})

	t.Run("interrupted claim", func(t *testing.T) {
		f := newWorkspaceFixture(t)
		// The state after the marker is durable and before the row commits.
		if _, err := f.store.db.ExecContext(t.Context(), `DELETE FROM workspace_root_binding`); err != nil {
			t.Fatal(err)
		}
		root, err := f.store.openWorkspaceRoot(t.Context(), f.path)
		if err != nil {
			t.Fatalf("finish an interrupted claim: %v", err)
		}
		defer root.Close()
		if _, _, err := root.createEmpty(t.Context(), workspaceRequest()); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("unsuitable directories", func(t *testing.T) {
		database := filepath.Join(t.TempDir(), "l1.sqlite")
		store := openWorkspaceStore(t, database)
		// The database's own folder, private or not, holds other files.
		if err := os.Chmod(filepath.Dir(database), 0o700); err != nil {
			t.Fatal(err)
		}
		refuse(t, store, filepath.Dir(database))
		shared := t.TempDir()
		if err := os.Chmod(shared, 0o755); err != nil {
			t.Fatal(err)
		}
		refuse(t, store, shared)
		if _, err := store.openWorkspaceRoot(t.Context(), "relative"); errorCode(err) != contract.ErrorInvalidRequest {
			t.Fatalf("relative root = %v", err)
		}
	})

	t.Run("ordinary database", func(t *testing.T) {
		store, err := openTestStore(t, filepath.Join(t.TempDir(), "l1.sqlite"), StoreOptions{})
		if err != nil {
			t.Fatal(err)
		}
		defer store.Close()
		path := filepath.Join(t.TempDir(), "workspace-root")
		if _, err := store.openWorkspaceRoot(t.Context(), path); err == nil {
			t.Fatal("a database without the Workspace schema opened a root")
		}
		if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("refusal touched the root: %v", err)
		}
	})
}

// These fixtures represent the names visible after an interruption. They do
// not simulate loss of durable storage or establish which writes reached it.
func unboundWorkspaceClaim(t *testing.T) (*Store, string, string, string) {
	t.Helper()
	database := filepath.Join(t.TempDir(), "l1.sqlite")
	store := openWorkspaceStore(t, database)
	path := filepath.Join(t.TempDir(), "workspace-root")
	if err := os.Mkdir(path, 0o700); err != nil {
		t.Fatal(err)
	}
	resolvedRoot, err := filepath.EvalSymlinks(path)
	if err != nil {
		t.Fatal(err)
	}
	resolvedDB, err := filepath.EvalSymlinks(database)
	if err != nil {
		t.Fatal(err)
	}
	binding := fmt.Sprintf("wefty workspace root v1\nroot %q\ndatabase %q\nauthority %s\n", resolvedRoot, resolvedDB, deploymentIDHash(store.deploymentID))
	return store, database, path, binding
}

const workspaceTestStage = workspaceRootMarker + durable.StagingSuffix + "-0123456789abcdef"

func assertWorkspaceBinding(t *testing.T, store *Store, want string) {
	t.Helper()
	var binding string
	err := store.db.QueryRowContext(t.Context(), `SELECT binding FROM workspace_root_binding WHERE singleton=1`).Scan(&binding)
	if want == "" {
		if !errors.Is(err, sql.ErrNoRows) {
			t.Fatalf("unbound database returned binding %q, %v", binding, err)
		}
	} else if err != nil || binding != want {
		t.Fatalf("binding = %q, %v; want %q", binding, err, want)
	}
}

func TestWorkspaceRootRetriesPublishedHardlink(t *testing.T) {
	for _, withStorage := range []bool{false, true} {
		t.Run(fmt.Sprintf("storage=%t", withStorage), func(t *testing.T) {
			store, database, path, binding := unboundWorkspaceClaim(t)
			stage := filepath.Join(path, workspaceTestStage)
			marker := filepath.Join(path, workspaceRootMarker)
			if err := os.WriteFile(stage, []byte(binding), 0o600); err != nil {
				t.Fatal(err)
			}
			if err := os.Link(stage, marker); err != nil {
				t.Fatal(err)
			}
			if withStorage {
				if err := os.Mkdir(filepath.Join(path, "workspaces"), 0o700); err != nil {
					t.Fatal(err)
				}
			}
			original, err := os.Lstat(stage)
			if err != nil {
				t.Fatal(err)
			}
			checkLinks := func() {
				t.Helper()
				for _, name := range []string{marker, stage} {
					info, err := os.Lstat(name)
					if err != nil || !os.SameFile(original, info) {
						t.Fatalf("claim changed %q: %v, %v", name, info, err)
					}
					if payload, err := os.ReadFile(name); err != nil || string(payload) != binding {
						t.Fatalf("claim changed marker bytes: %q, %v", payload, err)
					}
				}
				if entries, err := os.ReadDir(path); err != nil || len(entries) != 3 {
					t.Fatalf("root holds %v, %v; want marker, stage and storage", entries, err)
				}
			}
			root, err := store.openWorkspaceRoot(t.Context(), path)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { root.Close() })
			assertWorkspaceBinding(t, store, binding)
			checkLinks()
			created, replayed, err := root.createEmpty(t.Context(), workspaceRequest())
			if err != nil || replayed {
				t.Fatalf("create = %+v, %t, %v", created, replayed, err)
			}
			// A new Store can reopen a populated, committed root with the
			// preserved alias. No new initialization or cleanup is needed.
			reopenedStore, err := openTestStore(t, database, StoreOptions{})
			if err != nil {
				t.Fatal(err)
			}
			defer reopenedStore.Close()
			reopened, err := reopenedStore.openWorkspaceRoot(t.Context(), path)
			if err != nil {
				t.Fatal(err)
			}
			defer reopened.Close()
			assertWorkspaceBinding(t, reopenedStore, binding)
			checkLinks()
			if replay, found, err := reopened.createEmpty(t.Context(), workspaceRequest()); err != nil || !found || replay != created {
				t.Fatalf("reopen replay = %+v, %t, %v; want %+v", replay, found, err, created)
			}
		})
	}
}

func TestWorkspaceRootRefusesUnprovedClaim(t *testing.T) {
	for _, kind := range []string{"stage only", "independent equal bytes", "foreign marker", "unknown file", "wrong stage name", "extra hardlink", "populated storage", "storage symlink", "populated metadata"} {
		t.Run(kind, func(t *testing.T) {
			store, _, path, binding := unboundWorkspaceClaim(t)
			stage := filepath.Join(path, workspaceTestStage)
			marker := filepath.Join(path, workspaceRootMarker)
			storage := filepath.Join(path, "workspaces")
			write := func(name, payload string) {
				t.Helper()
				if err := os.WriteFile(name, []byte(payload), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			link := func(from, to string) {
				t.Helper()
				if err := os.Link(from, to); err != nil {
					t.Fatal(err)
				}
			}
			if kind == "wrong stage name" {
				stage += "-unknown"
			}
			payload := binding
			if kind == "foreign marker" {
				payload += "other authority"
			}
			write(stage, payload)
			switch kind {
			case "stage only":
			case "independent equal bytes":
				write(marker, binding)
			default:
				link(stage, marker)
			}
			switch kind {
			case "unknown file":
				write(filepath.Join(path, "unknown"), "keep")
			case "extra hardlink":
				link(marker, filepath.Join(t.TempDir(), "external"))
			case "populated storage":
				if err := os.Mkdir(storage, 0o700); err != nil {
					t.Fatal(err)
				}
				write(filepath.Join(storage, "keep"), "unknown Workspace")
			case "storage symlink":
				if err := os.Symlink(t.TempDir(), storage); err != nil {
					t.Fatal(err)
				}
			case "populated metadata":
				if _, err := store.db.ExecContext(t.Context(), `INSERT INTO workspaces(workspace_id,owner,name,object_format,created_ns) VALUES('existing','owner','name','sha256',1)`); err != nil {
					t.Fatal(err)
				}
			}
			entries, err := os.ReadDir(path)
			if err != nil {
				t.Fatal(err)
			}
			infos := make(map[string]os.FileInfo)
			bytes := make(map[string]string)
			for _, entry := range entries {
				info, err := entry.Info()
				if err != nil {
					t.Fatal(err)
				}
				infos[entry.Name()] = info
				if info.Mode().IsRegular() {
					data, err := os.ReadFile(filepath.Join(path, entry.Name()))
					if err != nil {
						t.Fatal(err)
					}
					bytes[entry.Name()] = string(data)
				}
			}
			root, err := store.openWorkspaceRoot(t.Context(), path)
			if root != nil {
				root.Close()
				t.Fatal("unproved claim returned a usable root")
			}
			if errorCode(err) != contract.ErrorConflict {
				t.Fatalf("unproved claim = %v; want conflict", err)
			}
			assertWorkspaceBinding(t, store, "")
			after, err := os.ReadDir(path)
			if err != nil || len(after) != len(entries) {
				t.Fatalf("refusal changed root entries: %v, %v", after, err)
			}
			for name, before := range infos {
				info, err := os.Lstat(filepath.Join(path, name))
				if err != nil || !os.SameFile(before, info) || info.Mode() != before.Mode() {
					t.Fatalf("refusal changed %q: %v, %v", name, info, err)
				}
				if want, regular := bytes[name]; regular {
					data, err := os.ReadFile(filepath.Join(path, name))
					if err != nil || string(data) != want {
						t.Fatalf("refusal changed %q bytes: %q, %v", name, data, err)
					}
				}
			}
			if kind == "populated storage" {
				if data, err := os.ReadFile(filepath.Join(storage, "keep")); err != nil || string(data) != "unknown Workspace" {
					t.Fatalf("refusal changed storage content: %q, %v", data, err)
				}
			}
		})
	}
}

func TestWorkspaceRootSerializesInitializers(t *testing.T) {
	t.Run("one database two roots", func(t *testing.T) {
		store, database, first, _ := unboundWorkspaceClaim(t)
		other, err := openTestStore(t, database, StoreOptions{})
		if err != nil {
			t.Fatal(err)
		}
		defer other.Close()
		second := filepath.Join(t.TempDir(), "workspace-root")
		if err := os.Mkdir(second, 0o700); err != nil {
			t.Fatal(err)
		}
		paths := []string{first, second}
		stores := []*Store{store, other}
		start := make(chan struct{})
		var wait sync.WaitGroup
		var results [2]error
		for i := range stores {
			wait.Go(func() {
				<-start
				root, err := stores[i].openWorkspaceRoot(t.Context(), paths[i])
				results[i] = err
				if root != nil {
					root.Close()
				}
			})
		}
		close(start)
		wait.Wait()
		winners := 0
		for i, err := range results {
			if err == nil {
				winners++
				continue
			}
			if errorCode(err) != contract.ErrorConflict {
				t.Fatalf("initializer %d = %v; want conflict", i, err)
			}
			if entries, err := os.ReadDir(paths[i]); err != nil || len(entries) != 0 {
				t.Fatalf("losing root has %v, %v; want untouched", entries, err)
			}
		}
		if winners != 1 {
			t.Fatalf("got %d simultaneous initializers; want one", winners)
		}
	})

	t.Run("two databases one root", func(t *testing.T) {
		store, _, path, binding := unboundWorkspaceClaim(t)
		other := openWorkspaceStore(t, filepath.Join(t.TempDir(), "other.sqlite"))
		previous := syncWorkspaceRootParent
		attempted := false
		syncWorkspaceRootParent = func(parent *os.Root) error {
			if !attempted {
				attempted = true
				// The first initializer holds its DB transaction and the root
				// lock. A second DB can get its own transaction but must refuse
				// immediately at the root, before inspecting or publishing.
				root, err := other.openWorkspaceRoot(t.Context(), path)
				if root != nil {
					root.Close()
					t.Fatal("second database initialized a locked root")
				}
				if errorCode(err) != contract.ErrorUnavailable {
					t.Fatalf("second initializer = %v; want busy refusal", err)
				}
				assertWorkspaceBinding(t, other, "")
				if entries, err := os.ReadDir(path); err != nil || len(entries) != 0 {
					t.Fatalf("busy initializer left entries: %v, %v", entries, err)
				}
			}
			return previous(parent)
		}
		t.Cleanup(func() { syncWorkspaceRootParent = previous })
		root, err := store.openWorkspaceRoot(t.Context(), path)
		if err != nil || !attempted {
			t.Fatalf("first initializer = %v, attempted=%t", err, attempted)
		}
		defer root.Close()
		assertWorkspaceBinding(t, store, binding)
		if loser, err := other.openWorkspaceRoot(t.Context(), path); errorCode(err) != contract.ErrorConflict {
			if loser != nil {
				loser.Close()
			}
			t.Fatalf("second initializer after commit = %v; want conflict", err)
		}
		assertWorkspaceBinding(t, other, "")
	})
}

func TestWorkspaceRootSettlesUnclearClaim(t *testing.T) {
	for _, committed := range []bool{false, true} {
		t.Run(fmt.Sprintf("committed=%t", committed), func(t *testing.T) {
			store, _, path, binding := unboundWorkspaceClaim(t)
			stage := filepath.Join(path, workspaceTestStage)
			marker := filepath.Join(path, workspaceRootMarker)
			if err := os.WriteFile(stage, []byte(binding), 0o600); err != nil {
				t.Fatal(err)
			}
			if err := os.Link(stage, marker); err != nil {
				t.Fatal(err)
			}
			before, err := os.Lstat(stage)
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			unclear := errors.New("injected unclear root commit")
			store.reconfigurationHook = func(point string) error {
				if committed && point == "workspace_root_committed" {
					cancel()
					return unclear
				}
				if !committed && point == "workspace_root_recorded" {
					cancel()
				}
				return nil
			}
			root, err := store.openWorkspaceRoot(ctx, path)
			if committed {
				if err != nil || root == nil {
					t.Fatalf("settled claim = %v, %v", root, err)
				}
				root.Close()
				assertWorkspaceBinding(t, store, binding)
			} else {
				if root != nil {
					root.Close()
					t.Fatal("unclear claim returned a usable root")
				}
				if errorCode(err) != contract.ErrorUnavailable {
					t.Fatalf("unclear claim = %v; want unavailable", err)
				}
				assertWorkspaceBinding(t, store, "")
			}
			store.reconfigurationHook = nil
			retry, err := store.openWorkspaceRoot(t.Context(), path)
			if err != nil {
				t.Fatal(err)
			}
			defer retry.Close()
			assertWorkspaceBinding(t, store, binding)
			for _, name := range []string{marker, stage} {
				if after, err := os.Lstat(name); err != nil || !os.SameFile(before, after) {
					t.Fatalf("retry replaced %q: %v, %v", name, after, err)
				}
			}
		})
	}
}
