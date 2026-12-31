package l1

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/Derek-X-Wang/wefty/contract"
	"github.com/Derek-X-Wang/wefty/l1/internal/workspaceblob"
)

// TestWorkspaceHistory uses synthetic Workspaces. The expected entries come
// from the creation and publication receipts, not from the lookup's own query.
func TestWorkspaceHistory(t *testing.T) {
	f := newWorkspaceFixture(t)
	clock := &fakeClock{now: time.Date(2026, 12, 31, 12, 0, 0, 0, time.UTC)}
	f.store.clock = clock

	create := func(key string) (workspaceCreation, *workspaceLifecycleGuard) {
		t.Helper()
		req := workspaceRequest()
		req.IdempotencyKey, req.Name = key, key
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

	// An ID discovered in one Workspace does not resolve in another, and does
	// not open a preview without that version's own authority.
	if err := f.store.withReadSnapshot(t.Context(), nil, func(ctx context.Context, reads readModel) error {
		record, found, err := reads.workspaceVersionRecord(ctx, a.WorkspaceID, first.VersionID)
		if err != nil || !found || record.Tree != first.Tree {
			t.Errorf("exact version = %+v, found=%t, err=%v", record, found, err)
		}
		if _, found, err := reads.workspaceVersionRecord(ctx, b.WorkspaceID, first.VersionID); err != nil || found {
			t.Errorf("version resolved in another Workspace: found=%t, err=%v", found, err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	_, reader, _ := workspacePreviewFixture()
	selection := workspacePreviewSelection{source: workspacePreviewSource, workspaceID: a.WorkspaceID, versionID: first.VersionID}
	if got := openWorkspacePreview(true, selection, reader, nil, nil); got != nil {
		t.Fatalf("listed version opened a preview without authority: %+v", got)
	}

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
