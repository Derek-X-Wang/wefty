package l1

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/Derek-X-Wang/wefty/contract"
	"github.com/Derek-X-Wang/wefty/l1/internal/workspaceblob"
)

func TestWorkspaceVerifiedEmptyReferencesLegacySchema(t *testing.T) {
	store, err := openTestStore(t, filepath.Join(t.TempDir(), "l1.sqlite"), StoreOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	// Install the actual pre-marker schema directly in a synthetic Store.
	const marker = "  verified_empty_root_binding TEXT CHECK(verified_empty_root_binding IS NULL OR (verified_empty_root_binding<>'' AND tree_bytes=0)),\n"
	emptySchema := workspaceSchemaWithoutNonemptyReferences()
	legacySchema := strings.Replace(emptySchema, marker, "", 1)
	if legacySchema == emptySchema {
		t.Fatal("legacy schema fixture did not remove the marker column")
	}
	if _, err := store.db.ExecContext(t.Context(), legacySchema); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "workspace-root")
	root, err := store.openWorkspaceRoot(t.Context(), path)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	request := workspaceRequest()
	created, replayed, err := root.createEmpty(t.Context(), request)
	if err != nil || replayed || created.WorkspaceID == "" || created.VersionID == "" {
		t.Fatalf("legacy create = %+v, %t, %v", created, replayed, err)
	}
	guard, err := root.acquireWorkspaceLifecycleGuard(created.WorkspaceID, workspaceLockShared)
	if err != nil {
		t.Fatal(err)
	}
	defer guard.Close()
	if got, err := root.readGuardedEmptyReferences(t.Context(), guard, created.WorkspaceID, created.VersionID); err == nil || got != (workspaceEmptyReferenceRecord{}) {
		t.Fatalf("legacy verified read = %+v, %v", got, err)
	}
	if err := root.prepareGuardedVersionIntegrity(t.Context(), guard, created.WorkspaceID, created.VersionID); err == nil {
		t.Fatal("pre-marker empty version passed integrity")
	}
	if replay, found, err := root.createEmpty(t.Context(), request); err != nil || !found || replay != created {
		t.Fatalf("legacy replay = %+v, %t, %v; want %+v", replay, found, err, created)
	}
	columns, err := sqliteTableColumns(t.Context(), store.db, "workspace_versions")
	if err != nil || !slices.Equal(columns, []string{"workspace_id", "version_id", "parent_version_id", "tree_oid", "tree_sha256", "tree_bytes", "writer", "created_ns"}) {
		t.Fatalf("legacy version columns = %v, %v", columns, err)
	}
	for _, table := range []string{"workspaces", "workspace_versions", "workspace_refs", "workspace_create_receipts"} {
		var count int
		if err := store.db.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM "+table).Scan(&count); err != nil || count != 1 {
			t.Fatalf("legacy %s count = %d, %v", table, count, err)
		}
	}
	var version string
	var revision int64
	var tree workspaceblob.Tree
	if err := store.db.QueryRowContext(t.Context(), `SELECT r.version_id, r.revision, v.tree_oid, v.tree_sha256, v.tree_bytes
		FROM workspace_refs r JOIN workspace_versions v ON v.workspace_id=r.workspace_id AND v.version_id=r.version_id
		WHERE r.workspace_id=? AND r.name='head'`, created.WorkspaceID).Scan(&version, &revision, &tree.OID, &tree.SHA256, &tree.Size); err != nil ||
		version != created.VersionID || revision != 1 || tree != created.Tree {
		t.Fatalf("legacy head = %s, %d, %+v, %v", version, revision, tree, err)
	}
	entries, err := os.ReadDir(filepath.Join(path, "workspaces"))
	if err != nil || len(entries) != 1 || entries[0].Name() != created.WorkspaceID {
		t.Fatalf("legacy Workspace directories = %v, %v", entries, err)
	}
}

func TestWorkspaceVerifiedEmptyReferencesAfterReopen(t *testing.T) {
	f := newWorkspaceFixture(t)
	request := workspaceRequest()
	created, _, err := f.root.createEmpty(t.Context(), request)
	if err != nil {
		t.Fatal(err)
	}
	request.IdempotencyKey = "other"
	request.ObjectFormat = workspaceblob.SHA1
	other, _, err := f.root.createEmpty(t.Context(), request)
	if err != nil {
		t.Fatal(err)
	}
	// A legacy version can name the exact same empty tree without possessing
	// a complete reference record. Make it the head to exercise explicit selection.
	const legacy = "legacy-version"
	exec := func(store *Store, query string, args ...any) {
		t.Helper()
		if _, err := store.db.ExecContext(t.Context(), query, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec(f.store, `INSERT INTO workspace_versions(workspace_id, version_id, parent_version_id, tree_oid, tree_sha256, tree_bytes, writer, created_ns)
		SELECT workspace_id, ?, version_id, tree_oid, tree_sha256, tree_bytes, writer, created_ns
		FROM workspace_versions WHERE workspace_id=? AND version_id=?`, legacy, created.WorkspaceID, created.VersionID)
	exec(f.store, `UPDATE workspace_refs SET version_id=?, revision=2 WHERE workspace_id=?`, legacy, created.WorkspaceID)
	if err := f.root.Close(); err != nil {
		t.Fatal(err)
	}
	if err := f.store.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen the file-backed Store independently, without installing schema or
	// supplying any previously staged references to the read path.
	store, err := openTestStore(t, f.database, StoreOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	root, err := store.openExistingWorkspaceRoot(t.Context(), f.path)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	guard, err := root.acquireWorkspaceLifecycleGuard(created.WorkspaceID, workspaceLockShared)
	if err != nil {
		t.Fatal(err)
	}
	defer guard.Close()
	otherGuard, err := root.acquireWorkspaceLifecycleGuard(other.WorkspaceID, workspaceLockShared)
	if err != nil {
		t.Fatal(err)
	}
	defer otherGuard.Close()

	for _, selection := range []struct {
		creation workspaceCreation
		guard    *workspaceLifecycleGuard
	}{{created, guard}, {other, otherGuard}} {
		c := selection.creation
		want := workspaceEmptyReferenceRecord{WorkspaceID: c.WorkspaceID, VersionID: c.VersionID,
			RootBinding: root.binding, ObjectFormat: c.ObjectFormat, Tree: c.Tree}
		if got, err := root.readGuardedEmptyReferences(t.Context(), selection.guard, c.WorkspaceID, c.VersionID); err != nil || got != want {
			t.Fatalf("reopened empty reference record = %+v, %v; want %+v", got, err, want)
		}
		if err := root.prepareGuardedVersionIntegrity(t.Context(), selection.guard, c.WorkspaceID, c.VersionID); err != nil {
			t.Fatalf("verified empty integrity: %v", err)
		}
	}
	refuse := func(guard *workspaceLifecycleGuard, workspaceID, versionID string) {
		t.Helper()
		if err := root.prepareGuardedVersionIntegrity(t.Context(), guard, workspaceID, versionID); err == nil {
			t.Fatal("unverified empty selection passed integrity")
		}
		if got, err := root.readGuardedEmptyReferences(t.Context(), guard, workspaceID, versionID); err == nil || got != (workspaceEmptyReferenceRecord{}) {
			t.Fatalf("unverified selection returned %+v, %v", got, err)
		}
	}
	refuse(guard, created.WorkspaceID, legacy)
	refuse(guard, created.WorkspaceID, other.VersionID)
	refuse(guard, created.WorkspaceID, "")
	refuse(otherGuard, created.WorkspaceID, created.VersionID)
	refuse(nil, created.WorkspaceID, created.VersionID)

	// Only in this isolated fixture, bypass the constraint to simulate a
	// damaged row containing both proof kinds. Preparation must reject it
	// without interpreting the nonempty record or accepting the empty marker.
	func() {
		conn, err := store.db.Conn(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		if _, err := conn.ExecContext(t.Context(), `PRAGMA ignore_check_constraints=ON`); err != nil {
			t.Fatal(err)
		}
		defer func() {
			if _, err := conn.ExecContext(t.Context(), `PRAGMA ignore_check_constraints=OFF`); err != nil {
				t.Fatal(err)
			}
		}()
		if _, err := conn.ExecContext(t.Context(), `UPDATE workspace_versions SET verified_nonempty_references=zeroblob(1) WHERE version_id=?`, created.VersionID); err != nil {
			t.Fatal(err)
		}
	}()
	if err := root.prepareGuardedVersionIntegrity(t.Context(), guard, created.WorkspaceID, created.VersionID); err == nil {
		t.Fatal("mixed empty and nonempty proof passed integrity")
	}
	exec(store, `UPDATE workspace_versions SET verified_nonempty_references=NULL WHERE version_id=?`, created.VersionID)

	// A receipt cannot supply completeness, even when it identifies this very
	// version. A foreign binding also cannot supply it.
	exec(store, `UPDATE workspace_versions SET verified_empty_root_binding=NULL WHERE version_id=?`, created.VersionID)
	refuse(guard, created.WorkspaceID, created.VersionID)
	exec(store, `UPDATE workspace_versions SET verified_empty_root_binding='foreign-root' WHERE version_id=?`, created.VersionID)
	refuse(guard, created.WorkspaceID, created.VersionID)
	// A positive marker is insufficient if the recorded root fails integrity.
	exec(store, `UPDATE workspace_versions SET verified_empty_root_binding=?, tree_sha256='bad' WHERE version_id=?`, root.binding, created.VersionID)
	refuse(guard, created.WorkspaceID, created.VersionID)
	if replay, found, err := root.createEmpty(t.Context(), workspaceRequest()); err != nil || !found || replay != created {
		t.Fatalf("creation receipt replay = %+v, %t, %v", replay, found, err)
	}
	if err := otherGuard.Close(); err != nil {
		t.Fatal(err)
	}
	if got, err := root.readGuardedEmptyReferences(t.Context(), otherGuard, other.WorkspaceID, other.VersionID); errorCode(err) != contract.ErrorConflict || got != (workspaceEmptyReferenceRecord{}) {
		t.Fatalf("closed guard returned %+v, %v", got, err)
	}
}
