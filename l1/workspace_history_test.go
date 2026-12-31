package l1

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/Derek-X-Wang/wefty/contract"
	"github.com/Derek-X-Wang/wefty/fabric"
	"github.com/Derek-X-Wang/wefty/l1/internal/workspaceblob"
)

// TestWorkspaceHistory uses synthetic Workspaces. The expected entries come
// from the creation and publication receipts, not from the lookup's own query.
func TestWorkspaceHistory(t *testing.T) {
	f := newWorkspaceFixture(t)
	clock := &fakeClock{now: time.Date(2026, 12, 31, 12, 0, 0, 0, time.UTC)}
	f.store.clock = clock
	_, reader, facts := workspacePreviewFixture()

	create := func(key string) (workspaceCreation, *workspaceLifecycleGuard) {
		t.Helper()
		req := workspaceRequest()
		req.IdempotencyKey, req.Name = key, key
		req.Owner = reader.UserID
		created, _, err := f.root.createEmpty(t.Context(), req)
		if err != nil {
			t.Fatal(err)
		}
		guard, err := f.root.acquireWorkspaceLifecycleGuard(created.WorkspaceID, workspaceLockShared)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { guard.Close() })
		return created, guard
	}
	publish := func(created workspaceCreation, guard *workspaceLifecycleGuard, revision int64, body string) workspaceVersionReceipt {
		t.Helper()
		version, err := f.root.publishGuardedVersion(t.Context(), guard, workspaceGuardedPublishRequest{
			WorkspaceID: created.WorkspaceID, Owner: created.Owner, Writer: created.Owner,
			ExpectedHeadRevision: revision, Limits: workspacePublishLimits(),
			Files: []workspaceStagedFile{{Name: "note.txt", Mode: workspaceblob.File, Body: []byte(body)}},
		})
		if err != nil {
			t.Fatal(err)
		}
		return version
	}
	check := func(created workspaceCreation, guard *workspaceLifecycleGuard, limit int, more bool, want ...workspaceHistoryEntry) {
		t.Helper()
		got, err := f.root.listGuardedHistory(t.Context(), guard, created.WorkspaceID, limit)
		if err != nil {
			t.Fatal(err)
		}
		same := func(a, b workspaceHistoryEntry) bool {
			return a.VersionID == b.VersionID && a.CreatedAt.Equal(b.CreatedAt)
		}
		if got.More != more || !slices.EqualFunc(got.Entries, want, same) {
			t.Fatalf("history with limit %d = %+v; want %+v, more=%t", limit, got, want, more)
		}
	}
	entry := func(version workspaceVersionReceipt) workspaceHistoryEntry {
		return workspaceHistoryEntry{VersionID: version.VersionID, CreatedAt: version.CreatedAt}
	}

	// Interleave two Workspaces with the same owner, so neither the owner nor
	// the creation time could separate their versions.
	a, guardA := create("a")
	b, guardB := create("b")
	clock.Advance(time.Minute)
	first := publish(a, guardA, a.HeadRevision, "first")
	clock.Advance(time.Minute)
	other := publish(b, guardB, b.HeadRevision, "other")
	clock.Advance(time.Minute)
	second := publish(a, guardA, first.HeadRevision, "second")

	emptyA := workspaceHistoryEntry{VersionID: a.VersionID, CreatedAt: a.CreatedAt}
	emptyB := workspaceHistoryEntry{VersionID: b.VersionID, CreatedAt: b.CreatedAt}
	check(a, guardA, workspaceHistoryLimit, false, entry(second), entry(first), emptyA)
	check(b, guardB, workspaceHistoryLimit, false, entry(other), emptyB)
	check(a, guardA, 3, false, entry(second), entry(first), emptyA)
	check(a, guardA, 2, true, entry(second), entry(first))
	check(a, guardA, 1, true, entry(second))

	// Fictional caller boundary: list authority is checked before any lookup,
	// even before opening a Workspace directory. This is a same-process
	// scenario, not an installed authority provider or release gate.
	listCalls := 0
	list := func(workspaceID string, authority func(string, fabric.Identity) bool) *workspaceHistory {
		if authority == nil || !authority(workspaceID, reader) {
			return nil
		}
		listCalls++
		guard, err := f.root.acquireWorkspaceLifecycleGuard(workspaceID, workspaceLockShared)
		if err != nil {
			t.Fatal(err)
		}
		defer guard.Close()
		history, err := f.root.listGuardedHistory(t.Context(), guard, workspaceID, workspaceHistoryLimit)
		if err != nil {
			t.Fatal(err)
		}
		return &history
	}
	deny := func(string, fabric.Identity) bool { return false }
	for _, id := range []string{a.WorkspaceID, "workspace_ffffffffffffffffffffffffffffffff"} {
		for _, authority := range []func(string, fabric.Identity) bool{deny, nil} {
			if got := list(id, authority); got != nil {
				t.Fatalf("unauthorized list disclosed %+v", got)
			}
		}
	}
	if listCalls != 0 {
		t.Fatal("unauthorized list reached storage")
	}
	allowList := func(id string, person fabric.Identity) bool {
		return id == a.WorkspaceID && person.Kind == reader.Kind && person.FabricID == reader.FabricID &&
			person.UserID == reader.UserID && person.DeviceID == reader.DeviceID
	}
	history := list(a.WorkspaceID, allowList)
	if history == nil || history.More || len(history.Entries) != 3 ||
		history.Entries[0].VersionID != second.VersionID ||
		history.Entries[1].VersionID != first.VersionID ||
		history.Entries[2].VersionID != a.VersionID || listCalls != 1 {
		t.Fatalf("authorized history = %+v, calls=%d", history, listCalls)
	}

	// Select the older published result by position in the actual listing.
	// Receipts serve as independent test expectations, not lookup inputs.
	selection := workspacePreviewSelection{source: workspacePreviewSource, workspaceID: a.WorkspaceID, versionID: history.Entries[1].VersionID}
	facts.selection = workspacePreviewSelection{source: workspacePreviewSource, workspaceID: a.WorkspaceID, versionID: first.VersionID}
	authority := func(selected workspacePreviewSelection, person fabric.Identity) workspacePreviewAuthority {
		if selected != facts.selection || person.Kind != reader.Kind || person.FabricID != reader.FabricID ||
			person.UserID != reader.UserID || person.DeviceID != reader.DeviceID {
			t.Fatal("preview authority received a different selection or reader")
		}
		return facts
	}
	coverageCalls := 0
	var body bytes.Buffer
	coverage := func(selected workspacePreviewSelection) *workspacePreviewSummary {
		coverageCalls++
		use, err := guardA.beginUse(f.root, selected.workspaceID, false, true)
		if err != nil {
			t.Fatal(err)
		}
		defer use.release()
		var version workspaceVersionRecord
		if err := f.store.withReadSnapshot(t.Context(), nil, func(ctx context.Context, reads readModel) error {
			binding, _, err := reads.workspaceRootBinding(ctx)
			if err != nil || binding != f.root.binding {
				t.Fatalf("root binding = %q, err=%v", binding, err)
			}
			var found bool
			version, found, err = reads.workspaceVersionRecord(ctx, selected.workspaceID, selected.versionID)
			if err != nil || !found || version.Tree != first.Tree {
				t.Fatalf("exact version = %+v, found=%t, err=%v", version, found, err)
			}
			if _, found, err := reads.workspaceVersionRecord(ctx, b.WorkspaceID, selected.versionID); err != nil || found {
				t.Fatalf("version resolved in another Workspace: found=%t, err=%v", found, err)
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		objects, err := use.openBlobStore(a.ObjectFormat)
		if err != nil {
			t.Fatal(err)
		}
		defer objects.Close()
		entries, err := objects.GetTree(version.Tree)
		blob := hashWorkspaceBlob(a.ObjectFormat, []byte("first"))
		if err != nil || len(entries) != 1 || entries[0] != (workspaceblob.TreeEntry{Name: "note.txt", Mode: workspaceblob.File, OID: blob.OID}) {
			t.Fatalf("selected tree = %+v, err=%v", entries, err)
		}
		if err := objects.Get(blob, &body); err != nil {
			t.Fatal(err)
		}
		return &workspacePreviewSummary{selection: selected, coverageComplete: true}
	}
	facts.readNow = false
	if got := openWorkspacePreview(true, selection, reader, nil, coverage); got != nil {
		t.Fatalf("listed version opened without authority: %+v", got)
	}
	if got := openWorkspacePreview(true, selection, reader, authority, coverage); got != nil {
		t.Fatalf("listed version opened with denied authority: %+v", got)
	}
	if coverageCalls != 0 || body.Len() != 0 {
		t.Fatal("listed identifier alone reached file reads")
	}
	facts.readNow = true
	want := workspacePreviewSummary{selection: selection, coverageComplete: true}
	if got := openWorkspacePreview(true, selection, reader, authority, coverage); got == nil || *got != want || coverageCalls != 1 || body.String() != "first" {
		t.Fatalf("selected preview = %+v, reads=%d, body=%q", got, coverageCalls, body.String())
	}
	// Reading the older content leaves the newer head and history intact.
	if err := f.store.withReadSnapshot(t.Context(), nil, func(ctx context.Context, reads readModel) error {
		head, found, err := reads.workspaceHeadState(ctx, a.WorkspaceID)
		if err != nil || !found || head.VersionID != second.VersionID || head.Revision != second.HeadRevision || head.Tree != second.Tree {
			t.Fatalf("head after preview = %+v, found=%t, err=%v", head, found, err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	check(a, guardA, workspaceHistoryLimit, false, entry(second), entry(first), emptyA)

	// Equal creation times fall back to the version ID.
	tied := publish(a, guardA, second.HeadRevision, "tied")
	newest := []workspaceHistoryEntry{entry(second), entry(tied)}
	if tied.VersionID > second.VersionID {
		slices.Reverse(newest)
	}
	check(a, guardA, 2, true, newest...)
}

func TestWorkspaceHistoryRefusals(t *testing.T) {
	f := newWorkspaceFixture(t)
	a, _, err := f.root.createEmpty(t.Context(), workspaceRequest())
	if err != nil {
		t.Fatal(err)
	}
	req := workspaceRequest()
	req.IdempotencyKey = "other"
	b, _, err := f.root.createEmpty(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	unpublished := "workspace_ffffffffffffffffffffffffffffffff"
	if err := os.Mkdir(filepath.Join(f.path, "workspaces", unpublished), 0o700); err != nil {
		t.Fatal(err)
	}
	acquire := func(workspaceID string) *workspaceLifecycleGuard {
		t.Helper()
		guard, err := f.root.acquireWorkspaceLifecycleGuard(workspaceID, workspaceLockShared)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { guard.Close() })
		return guard
	}
	held, released := acquire(a.WorkspaceID), acquire(a.WorkspaceID)
	if err := released.Close(); err != nil {
		t.Fatal(err)
	}

	for _, tt := range []struct {
		name        string
		guard       *workspaceLifecycleGuard
		workspaceID string
		limit       int
		want        contract.ErrorCode
	}{
		{"no guard", nil, a.WorkspaceID, 1, contract.ErrorConflict},
		{"released guard", released, a.WorkspaceID, 1, contract.ErrorConflict},
		{"guard for another Workspace", acquire(b.WorkspaceID), a.WorkspaceID, 1, contract.ErrorConflict},
		{"no limit", held, a.WorkspaceID, 0, contract.ErrorInvalidRequest},
		{"limit above the bound", held, a.WorkspaceID, workspaceHistoryLimit + 1, contract.ErrorInvalidRequest},
		{"unpublished directory", acquire(unpublished), unpublished, 1, contract.ErrorNotFound},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got, err := f.root.listGuardedHistory(t.Context(), tt.guard, tt.workspaceID, tt.limit)
			if errorCode(err) != tt.want || len(got.Entries) != 0 || got.More {
				t.Fatalf("history = %+v, %v; want only %q", got, err, tt.want)
			}
		})
	}
}
