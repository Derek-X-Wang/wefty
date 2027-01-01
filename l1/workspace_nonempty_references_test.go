package l1

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/Derek-X-Wang/wefty/contract"
	"github.com/Derek-X-Wang/wefty/l1/internal/workspaceblob"
)

func workspaceSchemaWithoutNonemptyReferences() string {
	const column = "  verified_nonempty_references BLOB CHECK(verified_nonempty_references IS NULL OR (verified_empty_root_binding IS NULL AND tree_bytes>0)),\n"
	return strings.Replace(workspaceSchema, column, "", 1)
}

func TestWorkspaceNonemptyReferencesAfterReopen(t *testing.T) {
	// The original bytes are used in publication and later only as the final
	// comparison oracle. No receipt or reference map crosses this boundary.
	const firstBody, secondBody = "alpha\r\n", "b\x00\xff"
	database, path := func() (string, string) {
		f, created, guard, request := newWorkspacePublicationFixture(t)
		request.Files = []workspaceStagedFile{
			{Name: "alpha.txt", Mode: workspaceblob.File, Body: []byte(firstBody)},
			{Name: "beta.bin", Mode: workspaceblob.File, Body: []byte(secondBody)},
		}
		first, err := f.root.publishGuardedVersion(t.Context(), guard, request)
		if err != nil || first.ParentVersionID != created.VersionID || first.HeadRevision != 2 {
			t.Fatalf("first publication = %+v, %v", first, err)
		}
		request.ExpectedHeadRevision = first.HeadRevision
		request.IdempotencyKey = "later"
		request.Files = []workspaceStagedFile{{Name: "alpha.txt", Mode: workspaceblob.File, Body: []byte("changed")}}
		later, err := f.root.publishGuardedVersion(t.Context(), guard, request)
		if err != nil || later.ParentVersionID != first.VersionID || later.Tree == first.Tree || later.HeadRevision != 3 {
			t.Fatalf("later publication = %+v, %v", later, err)
		}
		if err := errors.Join(guard.Close(), f.root.Close(), f.store.Close()); err != nil {
			t.Fatal(err)
		}
		return f.database, f.path
	}()
	store, err := openTestStore(t, database, StoreOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	root, err := store.openExistingWorkspaceRoot(t.Context(), path)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	// Discover the earlier version's exact identity from committed history.
	// The fixture has one Workspace and the later head's parent is V2.
	var workspaceID, versionID, headID string
	if err := store.db.QueryRowContext(t.Context(), `SELECT v.workspace_id, v.parent_version_id, v.version_id
		FROM workspace_refs h JOIN workspace_versions v ON h.workspace_id=v.workspace_id AND h.version_id=v.version_id
		WHERE h.name='head' AND h.revision=3`).Scan(&workspaceID, &versionID, &headID); err != nil || versionID == headID || versionID == "" {
		t.Fatalf("reopened selection = %q, %q, %q, %v", workspaceID, versionID, headID, err)
	}
	guard, err := root.acquireWorkspaceLifecycleGuard(workspaceID, workspaceLockShared)
	if err != nil {
		t.Fatal(err)
	}
	defer guard.Close()
	for _, file := range []struct{ name, want string }{{"alpha.txt", firstBody}, {"beta.bin", secondBody}} {
		body, err := root.readGuardedVersionFile(t.Context(), guard, workspaceID, versionID, []string{file.name})
		if err != nil || !bytes.Equal(body, []byte(file.want)) {
			t.Fatalf("older version read %s = %q, %v", file.name, body, err)
		}
	}
	refuse := func() {
		t.Helper()
		if body, err := root.readGuardedVersionFile(t.Context(), guard, workspaceID, versionID, []string{"alpha.txt"}); err == nil || body != nil {
			t.Fatalf("unverified exact version read = %q, %v", body, err)
		}
	}
	// A structurally encoded but incomplete record must fail even when the
	// selected file's own reference survived. Both files are refused.
	var record workspaceNonemptyReferenceRecord
	if err := store.withReadSnapshot(t.Context(), nil, func(ctx context.Context, reads readModel) error {
		var err error
		record, err = reads.workspaceNonemptyReferences(ctx, workspaceID, versionID, root.binding)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	for oid := range record.References {
		delete(record.References, oid)
		break
	}
	record.ChildCount = len(record.References)
	incomplete, err := record.encode()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.db.ExecContext(t.Context(), `UPDATE workspace_versions SET verified_nonempty_references=? WHERE version_id=?`, incomplete, versionID); err != nil {
		t.Fatal(err)
	}
	refuse()
	if body, err := root.readGuardedVersionFile(t.Context(), guard, workspaceID, versionID, []string{"beta.bin"}); err == nil || body != nil {
		t.Fatalf("incomplete exact version read = %q, %v", body, err)
	}
	// A bound record from the newer version cannot substitute for this one.
	if _, err := store.db.ExecContext(t.Context(), `UPDATE workspace_versions SET verified_nonempty_references=(
		SELECT verified_nonempty_references FROM workspace_versions WHERE workspace_id=? AND version_id=?)
		WHERE workspace_id=? AND version_id=?`, workspaceID, headID, workspaceID, versionID); err != nil {
		t.Fatal(err)
	}
	refuse()
	if _, err := store.db.ExecContext(t.Context(), `UPDATE workspace_versions SET verified_nonempty_references=zeroblob(?) WHERE version_id=?`, workspaceReferenceRecordBytes+1, versionID); err != nil {
		t.Fatal(err)
	}
	refuse()
	if _, err := store.db.ExecContext(t.Context(), `UPDATE workspace_versions SET verified_nonempty_references=NULL WHERE version_id=?`, versionID); err != nil {
		t.Fatal(err)
	}
	refuse()
}

func TestWorkspaceNonemptyReferencesLegacyPublication(t *testing.T) {
	store, err := openTestStore(t, filepath.Join(t.TempDir(), "l1.sqlite"), StoreOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	schema := workspaceSchemaWithoutNonemptyReferences()
	if schema == workspaceSchema {
		t.Fatal("fixture failed to remove nonempty reference column")
	}
	if _, err := store.db.ExecContext(t.Context(), schema); err != nil {
		t.Fatal(err)
	}
	root, err := store.openWorkspaceRoot(t.Context(), filepath.Join(t.TempDir(), "workspace-root"))
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	created, _, err := root.createEmpty(t.Context(), workspaceRequest())
	if err != nil {
		t.Fatal(err)
	}
	guard, err := root.acquireWorkspaceLifecycleGuard(created.WorkspaceID, workspaceLockShared)
	if err != nil {
		t.Fatal(err)
	}
	defer guard.Close()
	request := workspaceGuardedPublishRequest{
		WorkspaceID: created.WorkspaceID, Owner: created.Owner, Writer: created.Owner,
		ExpectedHeadRevision: 1, IdempotencyKey: "legacy", Limits: workspacePublishLimits(),
		Files: []workspaceStagedFile{{Name: "one", Mode: workspaceblob.File, Body: []byte("one")}},
	}
	store.reconfigurationHook = func(point string) error {
		if point == "workspace_publish_committed" {
			return errors.New("lost legacy reply")
		}
		return nil
	}
	first, err := root.publishGuardedVersion(t.Context(), guard, request)
	if err != nil || first.HeadRevision != 2 {
		t.Fatalf("legacy settlement = %+v, %v", first, err)
	}
	if replay, err := root.publishGuardedVersion(t.Context(), guard, request); err != nil || replay != first {
		t.Fatalf("legacy replay = %+v, %v; want %+v", replay, err, first)
	}
	if body, err := root.readGuardedVersionFile(t.Context(), guard, created.WorkspaceID, first.VersionID, []string{"one"}); err == nil || body != nil {
		t.Fatalf("legacy missing record = %q, %v", body, err)
	}
	if _, err := root.readGuardedEmptyReferences(t.Context(), guard, created.WorkspaceID, created.VersionID); err != nil {
		t.Fatal(err)
	}
	columns, err := sqliteTableColumns(t.Context(), store.db, "workspace_versions")
	if err != nil || len(columns) != 9 || columns[8] != "verified_empty_root_binding" {
		t.Fatalf("legacy schema = %v, %v", columns, err)
	}
}

func TestWorkspaceNonemptyReferencesUncertainCommit(t *testing.T) {
	for _, keyed := range []bool{false, true} {
		name := "unkeyed"
		if keyed {
			name = "keyed"
		}
		t.Run(name, func(t *testing.T) {
			f, created, guard, request := newWorkspacePublicationFixture(t)
			if !keyed {
				request.IdempotencyKey = ""
			}
			lost := errors.New("lost publication reply")
			f.store.reconfigurationHook = func(point string) error {
				if point == "workspace_publish_committed" {
					if _, err := f.store.db.ExecContext(t.Context(), `UPDATE workspace_versions SET verified_nonempty_references=NULL
						WHERE workspace_id=? AND parent_version_id=?`, created.WorkspaceID, created.VersionID); err != nil {
						t.Fatal(err)
					}
					return lost
				}
				return nil
			}
			receipt, err := f.root.publishGuardedVersion(t.Context(), guard, request)
			assertWorkspaceErrorReason(t, err, contract.ErrorUnavailable, "workspace_publish_outcome_unknown")
			if receipt != (workspaceVersionReceipt{}) || !errors.Is(err, lost) {
				t.Fatalf("missing record settlement = %+v, %v", receipt, err)
			}
			if keyed {
				if receipt, err := f.root.publishGuardedVersion(t.Context(), guard, request); err == nil || receipt != (workspaceVersionReceipt{}) {
					t.Fatalf("missing record replay = %+v, %v", receipt, err)
				}
			}
		})
	}
}

// The current staging request accepts flat file names only. Exercise nested
// trees at the existing private confirmation/commit boundary without widening
// that request or establishing a new keyed request format.
func TestWorkspaceNestedReferenceRecordAfterReopen(t *testing.T) {
	const directBody, nestedBody = "direct", "inside\x00directory"
	database, path := func() (string, string) {
		f, created, guard, request := newWorkspacePublicationFixture(t)
		use, err := guard.beginUse(f.root, created.WorkspaceID, false, true)
		if err != nil {
			t.Fatal(err)
		}
		defer use.release()
		files, err := use.openBlobStore(created.ObjectFormat)
		if err != nil {
			t.Fatal(err)
		}
		defer files.Close()
		direct, nested := hashWorkspaceBlob(created.ObjectFormat, []byte(directBody)), hashWorkspaceBlob(created.ObjectFormat, []byte(nestedBody))
		for _, blob := range []struct {
			ref  workspaceblob.Blob
			body string
		}{{direct, directBody}, {nested, nestedBody}} {
			if err := files.Put(blob.ref, strings.NewReader(blob.body)); err != nil {
				t.Fatal(err)
			}
		}
		refs := map[string]workspaceblob.ObjectRef{direct.OID: direct, nested.OID: nested}
		subtree, err := files.PutTree([]workspaceblob.TreeEntry{{Name: "inside", Mode: workspaceblob.File, OID: nested.OID}}, refs)
		if err != nil {
			t.Fatal(err)
		}
		refs[subtree.OID] = workspaceblob.ObjectRef(subtree)
		// Even a valid reference from the preceding version is extraneous.
		refs[created.Tree.OID] = workspaceblob.ObjectRef(created.Tree)
		tree, err := files.PutTree([]workspaceblob.TreeEntry{
			{Name: "direct", Mode: workspaceblob.File, OID: direct.OID},
			{Name: "sub", Mode: workspaceblob.Directory, OID: subtree.OID},
		}, refs)
		if err != nil {
			t.Fatal(err)
		}
		confirmed, err := files.ConfirmTreeReferences(tree, refs, boundedWorkspaceReferenceLimits(request.Limits))
		if err != nil || len(confirmed) != 3 || confirmed[subtree.OID] != workspaceblob.ObjectRef(subtree) || confirmed[created.Tree.OID] != (workspaceblob.ObjectRef{}) {
			t.Fatalf("nested confirmed references = %+v, %v", confirmed, err)
		}
		if err := files.Close(); err != nil {
			t.Fatal(err)
		}
		if err := use.verifyIdentity(f.root, created.WorkspaceID, false); err != nil {
			t.Fatal(err)
		}
		request.Files, request.IdempotencyKey = nil, ""
		head := workspaceHeadState{WorkspaceID: created.WorkspaceID, Owner: created.Owner, ObjectFormat: created.ObjectFormat,
			VersionID: created.VersionID, Revision: 1, Tree: created.Tree}
		published, err := f.root.commitGuardedVersion(t.Context(), use, request, "", head, tree, confirmed, true)
		if err != nil || published.HeadRevision != 2 {
			t.Fatalf("nested publication = %+v, %v", published, err)
		}
		if err := use.release(); err != nil {
			t.Fatal(err)
		}
		request.ExpectedHeadRevision = 2
		request.IdempotencyKey = "flat-head"
		request.Files = []workspaceStagedFile{{Name: "direct", Mode: workspaceblob.File, Body: []byte("newer")}}
		if _, err := f.root.publishGuardedVersion(t.Context(), guard, request); err != nil {
			t.Fatal(err)
		}
		if err := errors.Join(guard.Close(), f.root.Close(), f.store.Close()); err != nil {
			t.Fatal(err)
		}
		return f.database, f.path
	}()
	store, err := openTestStore(t, database, StoreOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	root, err := store.openExistingWorkspaceRoot(t.Context(), path)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	var workspaceID, versionID string
	if err := store.db.QueryRowContext(t.Context(), `SELECT v.workspace_id, v.parent_version_id
		FROM workspace_refs h JOIN workspace_versions v ON h.workspace_id=v.workspace_id AND h.version_id=v.version_id
		WHERE h.name='head' AND h.revision=3`).Scan(&workspaceID, &versionID); err != nil {
		t.Fatal(err)
	}
	guard, err := root.acquireWorkspaceLifecycleGuard(workspaceID, workspaceLockShared)
	if err != nil {
		t.Fatal(err)
	}
	defer guard.Close()
	for _, file := range []struct {
		components []string
		want       string
	}{{[]string{"direct"}, directBody}, {[]string{"sub", "inside"}, nestedBody}} {
		body, err := root.readGuardedVersionFile(t.Context(), guard, workspaceID, versionID, file.components)
		if err != nil || !bytes.Equal(body, []byte(file.want)) {
			t.Fatalf("nested version read %v = %q, %v", file.components, body, err)
		}
	}
}

func TestWorkspaceNonemptyReferenceBoundBeforePublication(t *testing.T) {
	f, created, guard, request := newWorkspacePublicationFixture(t)
	request.Limits = workspaceReferenceLimits()
	request.Limits.Objects++
	request.Files = nil
	// Distinct children exceed the private bound even with generous caller
	// limits. No version, head or receipt may be written.
	for i := range workspaceReferenceLimits().Objects {
		name := fmt.Sprintf("file-%d", i)
		request.Files = append(request.Files, workspaceStagedFile{Name: name, Mode: workspaceblob.File, Body: []byte(name)})
	}
	if receipt, err := f.root.publishGuardedVersion(t.Context(), guard, request); !errors.Is(err, workspaceblob.ErrInvalid) || receipt != (workspaceVersionReceipt{}) {
		t.Fatalf("oversized candidate = %+v, %v", receipt, err)
	}
	assertWorkspacePublicationState(t, f, created.WorkspaceID, created.VersionID, 1, 1, 0)
}
