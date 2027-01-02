package l1

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"path/filepath"
	"testing"

	"github.com/Derek-X-Wang/wefty/contract"
	"github.com/Derek-X-Wang/wefty/l1/internal/workspaceblob"
)

// Independently prepare synthetic content in a directory exclusively created
// for this candidate. The source IDs used by the test are intent labels; no
// source Workspace is opened or copied.
func prepareNonemptyCreationFixture(t *testing.T, root *workspaceRoot, format workspaceblob.ObjectFormat) (string, workspaceblob.Tree, map[string]workspaceblob.ObjectRef) {
	t.Helper()
	id := newID("workspace")
	files, err := workspaceblob.Create(root.dir, id, format)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := files.Close(); err != nil {
			t.Fatal(err)
		}
	}()
	body := []byte("independently prepared fixture content")
	blob := hashWorkspaceBlob(format, body)
	if err := files.Put(blob, bytes.NewReader(body)); err != nil {
		t.Fatal(err)
	}
	refs := map[string]workspaceblob.ObjectRef{blob.OID: blob}
	tree, err := files.PutTree([]workspaceblob.TreeEntry{{Name: "fixture.txt", Mode: workspaceblob.File, OID: blob.OID}}, refs)
	if err != nil {
		t.Fatal(err)
	}
	confirmed, err := files.ConfirmTreeReferences(tree, refs, workspaceReferenceLimits())
	if err != nil || tree.Size <= 0 || !maps.Equal(confirmed, refs) {
		t.Fatalf("confirm nonempty destination = %+v, %v", confirmed, err)
	}
	return id, tree, confirmed
}

func assertInitialCreationCounts(t *testing.T, store *Store, want int) {
	t.Helper()
	for _, table := range []string{"workspaces", "workspace_versions", "workspace_refs", "workspace_create_receipts"} {
		var count int
		if err := store.db.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM "+table).Scan(&count); err != nil || count != want {
			t.Fatalf("%s count = %d, want %d, err=%v", table, count, want, err)
		}
	}
	var publications int
	if err := store.db.QueryRowContext(t.Context(), `SELECT COUNT(*) FROM workspace_publish_receipts`).Scan(&publications); err != nil || publications != 0 {
		t.Fatalf("child publication receipts = %d, err=%v", publications, err)
	}
}

func TestWorkspaceCreateVerifiedNonemptyInitialVersion(t *testing.T) {
	f := newWorkspaceFixture(t)
	ctx := t.Context()
	request := workspaceRequest()
	request.Owner = "fixture-creator"
	initial := workspaceNonemptyInitialVersion{sourceWorkspaceID: newID("workspace"), sourceVersionID: newID("workspace_version")}
	failedID, tree, refs := prepareNonemptyCreationFixture(t, f.root, request.ObjectFormat)
	initial.references = refs
	if _, _, err := f.root.publishWorkspace(ctx, request, failedID, tree, nil); errorCode(err) != contract.ErrorConflict {
		t.Fatalf("nonempty creation without proof = %v", err)
	}
	missing := initial
	missing.references = nil
	if _, _, err := f.root.publishWorkspace(ctx, request, failedID, tree, &missing); errorCode(err) != contract.ErrorConflict {
		t.Fatalf("nonempty creation without child references = %v", err)
	}
	assertInitialCreationCounts(t, f.store, 0)

	// Fail after all four inserts, before commit. The old prepared directory
	// remains fixture-owned and no later creation adopts it.
	injected := errors.New("fixture creation rollback")
	f.store.reconfigurationHook = func(point string) error {
		if point == "workspace_create_recorded" {
			return injected
		}
		return nil
	}
	if created, replayed, err := f.root.publishWorkspace(ctx, request, failedID, tree, &initial); !errors.Is(err, injected) || replayed || created != (workspaceCreation{}) {
		t.Fatalf("failed nonempty creation = %+v, %t, %v", created, replayed, err)
	}
	f.store.reconfigurationHook = nil
	assertInitialCreationCounts(t, f.store, 0)

	id, tree, refs := prepareNonemptyCreationFixture(t, f.root, request.ObjectFormat)
	initial.references = refs
	// Settle a lost reply after commit through the same durable receipt used
	// by ordinary creation. The destination must already be complete.
	f.store.reconfigurationHook = func(point string) error {
		if point == "workspace_create_committed" {
			return errors.New("fixture lost creation reply")
		}
		return nil
	}
	created, replayed, err := f.root.publishWorkspace(ctx, request, id, tree, &initial)
	f.store.reconfigurationHook = nil
	if err != nil || replayed || created.WorkspaceID != id || created.VersionID == "" || created.Owner != request.Owner || created.Tree != tree || created.HeadRevision != 1 {
		t.Fatalf("nonempty first version = %+v, %t, %v", created, replayed, err)
	}
	assertInitialCreationCounts(t, f.store, 1)

	// The exact head and reference readers must see the committed first
	// version and complete destination-bound record, even without a child
	// publication receipt. Only the creator is recorded as writer.
	if err := f.store.withReadSnapshot(ctx, nil, func(ctx context.Context, reads readModel) error {
		head, found, err := reads.workspaceHeadState(ctx, id)
		if err != nil || !found || head.VersionID != created.VersionID || head.Revision != 1 || head.Tree != tree || head.Owner != request.Owner || head.ObjectFormat != request.ObjectFormat {
			return fmt.Errorf("created head = %+v, found=%t, err=%v", head, found, err)
		}
		version, found, err := reads.workspaceVersionRecord(ctx, id, created.VersionID)
		if err != nil || !found || version.ParentVersionID != "" || version.Writer != request.Owner || version.Tree != tree {
			return fmt.Errorf("created first version = %+v, found=%t, err=%v", version, found, err)
		}
		record, err := reads.workspaceNonemptyReferences(ctx, id, created.VersionID, f.root.binding)
		if err != nil || record.WorkspaceID != id || record.VersionID != created.VersionID || record.Tree != tree || !maps.Equal(record.References, refs) {
			return fmt.Errorf("created nonempty record = %+v, err=%v", record, err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	guard, err := f.root.acquireWorkspaceLifecycleGuard(id, workspaceLockShared)
	if err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(f.root.prepareGuardedVersionIntegrity(ctx, guard, id, created.VersionID), guard.Close()); err != nil {
		t.Fatal(err)
	}

	// The same intent can settle to the first receipt even with another
	// exclusively prepared directory. Neither changed selection nor an empty
	// creation request may reuse that receipt.
	retryID, retryTree, retryRefs := prepareNonemptyCreationFixture(t, f.root, request.ObjectFormat)
	initial.references = retryRefs
	if again, replayed, err := f.root.publishWorkspace(ctx, request, retryID, retryTree, &initial); err != nil || !replayed || again != created {
		t.Fatalf("nonempty creation replay = %+v, %t, %v", again, replayed, err)
	}
	for _, changed := range []workspaceNonemptyInitialVersion{
		{sourceWorkspaceID: newID("workspace"), sourceVersionID: initial.sourceVersionID, references: retryRefs},
		{sourceWorkspaceID: initial.sourceWorkspaceID, sourceVersionID: newID("workspace_version"), references: retryRefs},
	} {
		if _, _, err := f.root.publishWorkspace(ctx, request, retryID, retryTree, &changed); errorCode(err) != contract.ErrorIdempotencyConflict {
			t.Fatalf("changed source selection replay = %v", err)
		}
	}
	if _, _, err := f.root.createEmpty(ctx, request); errorCode(err) != contract.ErrorIdempotencyConflict {
		t.Fatalf("empty creation with the nonempty receipt key = %v", err)
	}
	assertInitialCreationCounts(t, f.store, 1)
}

func TestWorkspaceCreateNonemptyInitialVersionRefusesOldSchema(t *testing.T) {
	store, err := openTestStore(t, filepath.Join(t.TempDir(), "l1.sqlite"), StoreOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if _, err := store.db.ExecContext(t.Context(), workspaceSchemaWithoutNonemptyReferences()); err != nil {
		t.Fatal(err)
	}
	root, err := store.openWorkspaceRoot(t.Context(), filepath.Join(t.TempDir(), "root"))
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	request := workspaceRequest()
	id, tree, refs := prepareNonemptyCreationFixture(t, root, request.ObjectFormat)
	initial := workspaceNonemptyInitialVersion{sourceWorkspaceID: newID("workspace"), sourceVersionID: newID("workspace_version"), references: refs}
	if _, _, err := root.publishWorkspace(t.Context(), request, id, tree, &initial); errorCode(err) != contract.ErrorConflict {
		t.Fatalf("nonempty creation on old schema = %v", err)
	}
	assertInitialCreationCounts(t, store, 0)
}
