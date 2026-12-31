package l1

import (
	"bytes"
	"context"
	"fmt"
	"testing"

	"github.com/Derek-X-Wang/wefty/fabric"
	"github.com/Derek-X-Wang/wefty/l1/internal/workspaceblob"
	"github.com/Derek-X-Wang/wefty/l1/internal/workspacefile"
)

type workspaceDemoVersion struct {
	workspaceVersionReceipt
	files []workspaceStagedFile
	refs  map[string]workspaceblob.ObjectRef
}

// TestWorkspacePreviewDemo shows two exact opens of known versions.
// Only the fixture connects the preview decision to the guarded reads.
func TestWorkspacePreviewDemo(t *testing.T) {
	f := newWorkspaceFixture(t)
	selection, reader, facts := workspacePreviewFixture()
	req := workspaceRequest()
	req.Owner = reader.UserID
	created, _, err := f.root.createEmpty(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	selection.workspaceID = created.WorkspaceID
	guard, err := f.root.acquireWorkspaceLifecycleGuard(created.WorkspaceID, workspaceLockShared)
	if err != nil {
		t.Fatal(err)
	}
	defer guard.Close()

	publish := func(revision int64, title, start string) workspaceDemoVersion {
		t.Helper()
		files := []workspaceStagedFile{
			{Name: "agenda.txt", Mode: workspaceblob.File, Body: []byte(title)},
			{Name: "start.txt", Mode: workspaceblob.File, Body: []byte(start)},
		}
		version, err := f.root.publishGuardedVersion(t.Context(), guard, workspaceGuardedPublishRequest{
			WorkspaceID: created.WorkspaceID, Owner: req.Owner, Writer: req.Owner,
			ExpectedHeadRevision: revision, Files: files, Limits: workspacePublishLimits(),
		})
		if err != nil {
			t.Fatal(err)
		}
		// Retain trusted child refs from this session's synthetic inputs.
		// The bound root alone cannot recover child digests or sizes.
		refs := make(map[string]workspaceblob.ObjectRef)
		for _, file := range files {
			ref := hashWorkspaceBlob(version.ObjectFormat, file.Body)
			refs[ref.OID] = ref
		}
		return workspaceDemoVersion{version, files, refs}
	}
	old := publish(created.HeadRevision, "Rehearsal", "10 AM")
	head := publish(old.HeadRevision, "Demo", "2 PM")
	if err := guard.Close(); err != nil {
		t.Fatal(err)
	}
	if head.ParentVersionID != old.VersionID || head.Tree == old.Tree {
		t.Fatal("expected two different consecutive Workspace versions")
	}

	authority := func(workspacePreviewSelection, fabric.Identity) workspacePreviewAuthority { return facts }
	show := func(label string, want workspaceDemoVersion) {
		t.Helper()
		requested := selection
		requested.versionID = want.VersionID
		facts.selection = requested
		var rows []string
		coverage := func(selected workspacePreviewSelection) *workspacePreviewSummary {
			rows = readWorkspaceDemoFiles(t, f, selected, head.workspaceVersionReceipt, want)
			return &workspacePreviewSummary{selection: selected, coverageComplete: true}
		}
		got := openWorkspacePreview(true, requested, reader, authority, coverage)
		if got == nil || got.selection != requested || !got.coverageComplete || len(rows) != 2 {
			t.Fatal("expected the exact selection and both verified files")
		}
		t.Logf("%s %s", label, got.selection.versionID)
		for _, row := range rows {
			t.Log(row)
		}
	}
	show("Head", head)
	show("Selected earlier version", old)

	deny := func(label string, enabled bool, requested workspacePreviewSelection) {
		t.Helper()
		coverage := func(workspacePreviewSelection) *workspacePreviewSummary {
			t.Fatal("refused preview reached the file reader")
			return nil
		}
		if openWorkspacePreview(enabled, requested, reader, authority, coverage) != nil {
			t.Fatal("refused preview returned a summary")
		}
		t.Logf("%s refused", label)
	}
	selection.versionID = old.VersionID
	facts.selection = selection
	deny("Disabled preview", false, selection)
	facts.readNow = false
	deny("Revoked access", true, selection)
	facts.readNow = true
	facts.selection.versionID = head.VersionID
	deny("Head authority for an earlier selection", true, selection)
	selection.versionID = ""
	deny("Unspecified version", true, selection)
}

func readWorkspaceDemoFiles(t *testing.T, f *workspaceFixture, selected workspacePreviewSelection, head workspaceVersionReceipt, want workspaceDemoVersion) []string {
	t.Helper()
	root, err := f.store.openExistingWorkspaceRoot(t.Context(), f.path)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	guard, err := root.acquireWorkspaceLifecycleGuard(selected.workspaceID, workspaceLockShared)
	if err != nil {
		t.Fatal(err)
	}
	defer guard.Close()
	use, err := guard.beginUse(root, selected.workspaceID, false, true)
	if err != nil {
		t.Fatal(err)
	}
	defer use.release()

	var version workspaceVersionRecord
	if err := root.store.withReadSnapshot(t.Context(), nil, func(ctx context.Context, reads readModel) error {
		binding, _, err := reads.workspaceRootBinding(ctx)
		if err != nil || binding != root.binding {
			return fmt.Errorf("expected the bound Workspace root, err=%v", err)
		}
		current, found, err := reads.workspaceHeadState(ctx, selected.workspaceID)
		if err != nil || !found || current.VersionID != head.VersionID || current.Tree != head.Tree {
			return fmt.Errorf("expected the newer head, err=%v", err)
		}
		version, found, err = reads.workspaceVersionRecord(ctx, selected.workspaceID, selected.versionID)
		if err != nil || !found || version.WorkspaceID != selected.workspaceID || version.VersionID != want.VersionID || version.Tree != want.Tree {
			return fmt.Errorf("expected the selected version and tree, err=%v", err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	store, err := use.openBlobStore(want.ObjectFormat)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	entries, err := store.GetTree(version.Tree)
	if err != nil || len(entries) != len(want.files) {
		t.Fatalf("listed %d entries, want %d, err=%v", len(entries), len(want.files), err)
	}
	var rows []string
	for i, entry := range entries {
		if entry.Name != want.files[i].Name || entry.Mode != want.files[i].Mode {
			t.Fatalf("unexpected entry at index %d", i)
		}
		body, err := workspacefile.ReadFile(store, version.Tree, want.refs, []string{entry.Name})
		if err != nil || !bytes.Equal(body, want.files[i].Body) {
			t.Fatalf("unexpected file at index %d, err=%v", i, err)
		}
		rows = append(rows, fmt.Sprintf("  %s = %q", entry.Name, body))
	}
	return rows
}
