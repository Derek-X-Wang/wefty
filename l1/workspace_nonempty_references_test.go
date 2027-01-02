package l1

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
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
	if err := root.prepareGuardedVersionIntegrity(t.Context(), guard, workspaceID, versionID); err != nil {
		t.Fatalf("older version integrity: %v", err)
	}
	for _, file := range []struct{ name, want string }{{"alpha.txt", firstBody}, {"beta.bin", secondBody}} {
		body, err := root.readGuardedVersionFile(t.Context(), guard, workspaceID, versionID, []string{file.name})
		if err != nil || !bytes.Equal(body, []byte(file.want)) {
			t.Fatalf("older version read %s = %q, %v", file.name, body, err)
		}
	}
	refuse := func() {
		t.Helper()
		if err := root.prepareGuardedVersionIntegrity(t.Context(), guard, workspaceID, versionID); err == nil {
			t.Fatal("unverified exact version passed integrity preparation")
		}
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
	if err := root.prepareGuardedVersionIntegrity(t.Context(), guard, created.WorkspaceID, created.VersionID); err != nil {
		t.Fatalf("legacy verified empty integrity: %v", err)
	}
	if err := root.prepareGuardedVersionIntegrity(t.Context(), guard, created.WorkspaceID, first.VersionID); err == nil {
		t.Fatal("legacy nonempty version passed integrity without a reference record")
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
	database, path, workspaceID, versionID, headID := func() (string, string, string, string, string) {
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
		subtree, err := files.PutTree([]workspaceblob.TreeEntry{
			{Name: "inside", Mode: workspaceblob.File, OID: nested.OID},
			// A suspected filename aliases the already reachable ordinary blob.
			{Name: "id_ed25519", Mode: workspaceblob.File, OID: direct.OID},
		}, refs)
		if err != nil {
			t.Fatal(err)
		}
		refs[subtree.OID] = workspaceblob.ObjectRef(subtree)
		// Even a valid reference from the preceding version is extraneous.
		refs[created.Tree.OID] = workspaceblob.ObjectRef(created.Tree)
		tree, err := files.PutTree([]workspaceblob.TreeEntry{
			{Name: "direct", Mode: workspaceblob.File, OID: direct.OID},
			{Name: "direct-alias", Mode: workspaceblob.File, OID: direct.OID},
			{Name: "sub", Mode: workspaceblob.Directory, OID: subtree.OID},
			{Name: "sub-alias", Mode: workspaceblob.Directory, OID: subtree.OID},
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
		later, err := f.root.publishGuardedVersion(t.Context(), guard, request)
		if err != nil || later.ParentVersionID != published.VersionID || later.VersionID == published.VersionID || later.HeadRevision != 3 {
			t.Fatalf("later publication = %+v, %v", later, err)
		}
		if err := errors.Join(guard.Close(), f.root.Close(), f.store.Close()); err != nil {
			t.Fatal(err)
		}
		// Only exact version identities cross the reopen boundary. The reader
		// must recover every trusted reference from committed metadata.
		return f.database, f.path, created.WorkspaceID, published.VersionID, later.VersionID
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
	if err := guard.Close(); err != nil {
		t.Fatal(err)
	}
	// Each preparation pins the existing lifecycle guard only for its read.
	// Closing the caller-owned guard must permit exclusive acquisition even
	// after a failed walk. No readiness value or content leaves the operation.
	prepare := func(selectedVersion string) error {
		t.Helper()
		guard, err := root.acquireWorkspaceLifecycleGuard(workspaceID, workspaceLockShared)
		if err != nil {
			t.Fatal(err)
		}
		prepared := root.prepareGuardedVersionIntegrity(t.Context(), guard, workspaceID, selectedVersion)
		if err := guard.Close(); err != nil {
			t.Fatal(err)
		}
		exclusive, err := root.acquireWorkspaceLifecycleGuard(workspaceID, workspaceLockExclusive)
		if err != nil {
			t.Fatalf("preparation retained storage protection: %v", err)
		}
		if err := exclusive.Close(); err != nil {
			t.Fatal(err)
		}
		return prepared
	}
	if err := prepare(versionID); err != nil {
		t.Fatalf("older nested version integrity: %v", err)
	}
	if err := prepare(""); err == nil {
		t.Fatal("missing selection passed integrity")
	}
	if err := prepare("missing-version"); err == nil {
		t.Fatal("absent version passed integrity")
	}
	if err := root.prepareGuardedVersionIntegrity(t.Context(), guard, workspaceID, versionID); err == nil {
		t.Fatal("closed guard passed integrity")
	}
	if err := root.prepareGuardedVersionIntegrity(t.Context(), nil, workspaceID, versionID); err == nil {
		t.Fatal("missing guard passed integrity")
	}
	screenGuard, err := root.acquireWorkspaceLifecycleGuard(workspaceID, workspaceLockShared)
	if err != nil {
		t.Fatal(err)
	}
	defer screenGuard.Close()
	if err := root.prepareGuardedVersionScreening(t.Context(), screenGuard, workspaceID, versionID); err != workspaceblob.ErrSuspectedCredential {
		t.Fatal("older version did not refuse the nested suspected filename")
	}
	if err := root.prepareGuardedVersionScreening(t.Context(), screenGuard, workspaceID, headID); err != nil {
		t.Fatal("ordinary newer version failed the supported screening rules")
	}
	if err := root.prepareGuardedVersionScreening(t.Context(), screenGuard, workspaceID, "missing-version"); err != workspaceblob.ErrScreeningIncomplete {
		t.Fatal("unknown version did not refuse screening")
	}
	if err := screenGuard.Close(); err != nil {
		t.Fatal(err)
	}
	if err := root.prepareGuardedVersionScreening(t.Context(), screenGuard, workspaceID, versionID); err != workspaceblob.ErrScreeningIncomplete {
		t.Fatal("closed guard did not refuse screening")
	}
	exclusive, err := root.acquireWorkspaceLifecycleGuard(workspaceID, workspaceLockExclusive)
	if err != nil {
		t.Fatal("screening retained storage protection")
	}
	if err := exclusive.Close(); err != nil {
		t.Fatal(err)
	}

	// Damage only the nested sibling from the old version. Its full reference
	// remains committed, and the direct file's guarded point read still works.
	// The known synthetic digest is used only to locate that fixture object.
	nested := hashWorkspaceBlob(workspaceblob.SHA256, []byte(nestedBody))
	nestedPath := filepath.Join(path, "workspaces", workspaceID, "objects", nested.OID[:2], nested.OID[2:])
	if err := os.Remove(nestedPath); err != nil {
		t.Fatal(err)
	}
	checkDirect := func() {
		t.Helper()
		guard, err := root.acquireWorkspaceLifecycleGuard(workspaceID, workspaceLockShared)
		if err != nil {
			t.Fatal(err)
		}
		defer guard.Close()
		body, err := root.readGuardedVersionFile(t.Context(), guard, workspaceID, versionID, []string{"direct"})
		if err != nil || string(body) != directBody {
			t.Fatalf("direct point read after sibling damage: %v", err)
		}
	}
	checkDirect()
	if err := prepare(versionID); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("missing nested sibling integrity: %v", err)
	}
	if err := os.WriteFile(nestedPath, []byte("invalid loose object"), 0600); err != nil {
		t.Fatal(err)
	}
	checkDirect()
	if err := prepare(versionID); !errors.Is(err, workspaceblob.ErrIntegrity) {
		t.Fatalf("invalid nested sibling integrity: %v", err)
	}
	if err := prepare(headID); err != nil {
		t.Fatalf("intact newer version integrity: %v", err)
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
