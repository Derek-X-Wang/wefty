package l1

import (
	"testing"

	"github.com/Derek-X-Wang/wefty/contract"
	"github.com/Derek-X-Wang/wefty/l1/internal/workspaceblob"
)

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
	}
	refuse := func(guard *workspaceLifecycleGuard, workspaceID, versionID string) {
		t.Helper()
		if got, err := root.readGuardedEmptyReferences(t.Context(), guard, workspaceID, versionID); err == nil || got != (workspaceEmptyReferenceRecord{}) {
			t.Fatalf("unverified selection returned %+v, %v", got, err)
		}
	}
	refuse(guard, created.WorkspaceID, legacy)
	refuse(guard, created.WorkspaceID, other.VersionID)
	refuse(guard, created.WorkspaceID, "")
	refuse(otherGuard, created.WorkspaceID, created.VersionID)
	refuse(nil, created.WorkspaceID, created.VersionID)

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
