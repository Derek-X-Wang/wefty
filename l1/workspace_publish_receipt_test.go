package l1

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"testing"

	"github.com/Derek-X-Wang/wefty/contract"
	"github.com/Derek-X-Wang/wefty/l1/internal/workspaceblob"
)

func newWorkspacePublicationFixture(t *testing.T) (*workspaceFixture, workspaceCreation, *workspaceLifecycleGuard, workspaceGuardedPublishRequest) {
	t.Helper()
	f := newWorkspaceFixture(t)
	created, _, err := f.root.createEmpty(t.Context(), workspaceRequest())
	if err != nil {
		t.Fatal(err)
	}
	guard, err := f.root.acquireWorkspaceLifecycleGuard(created.WorkspaceID, workspaceLockShared)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { guard.Close() })
	files := []workspaceStagedFile{
		{Name: "notes.txt", Mode: workspaceblob.File, Body: []byte("notes")},
		{Name: "readme.txt", Mode: workspaceblob.File, Body: []byte("readme")},
	}
	return f, created, guard, workspaceGuardedPublishRequest{
		WorkspaceID:          created.WorkspaceID,
		Owner:                created.Owner,
		Writer:               created.Owner,
		IdempotencyKey:       workspaceRequest().IdempotencyKey,
		ExpectedHeadRevision: 1,
		Files:                files,
		Limits:               workspacePublishLimits(),
	}
}

func assertWorkspacePublicationState(t *testing.T, f *workspaceFixture, workspaceID, versionID string, revision, versions, receipts int) {
	t.Helper()
	var head string
	var headRev, versionCount, receiptCount, createCount int
	err := f.store.db.QueryRowContext(t.Context(), `SELECT version_id, revision,
		(SELECT COUNT(*) FROM workspace_versions WHERE workspace_id=r.workspace_id),
		(SELECT COUNT(*) FROM workspace_publish_receipts WHERE workspace_id=r.workspace_id),
		(SELECT COUNT(*) FROM workspace_create_receipts)
		FROM workspace_refs r WHERE workspace_id=? AND name='head'`, workspaceID).
		Scan(&head, &headRev, &versionCount, &receiptCount, &createCount)
	if err != nil || head != versionID || headRev != revision || versionCount != versions || receiptCount != receipts || createCount != 1 {
		t.Fatalf("head=(%s,%d) versions=%d publish receipts=%d create receipts=%d err=%v; want (%s,%d) %d/%d/1",
			head, headRev, versionCount, receiptCount, createCount, err, versionID, revision, versions, receipts)
	}
}

func openCompetingWorkspacePublication(t *testing.T, f *workspaceFixture, workspaceID string) (*workspaceRoot, *workspaceLifecycleGuard) {
	t.Helper()
	store, err := openTestStore(t, f.database, StoreOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })
	root, err := store.openWorkspaceRoot(t.Context(), f.path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { root.Close() })
	guard, err := root.acquireWorkspaceLifecycleGuard(workspaceID, workspaceLockShared)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { guard.Close() })
	return root, guard
}

func TestWorkspacePublicationReceiptReplaysOriginal(t *testing.T) {
	f, created, guard, request := newWorkspacePublicationFixture(t)
	assertWorkspacePublicationState(t, f, created.WorkspaceID, created.VersionID, 1, 1, 0)
	first, err := f.root.publishGuardedVersion(t.Context(), guard, request)
	if err != nil || first.VersionID == "" || first.ParentVersionID != created.VersionID || first.HeadRevision != 2 {
		t.Fatalf("first publication = %+v, %v", first, err)
	}
	assertWorkspacePublicationState(t, f, created.WorkspaceID, first.VersionID, 2, 2, 1)

	// A different key deliberately publishes the same content as V3. Replays
	// of the first key must still return V2 and its original head revision.
	other := request
	other.IdempotencyKey = "another-publication"
	other.ExpectedHeadRevision = 2
	later, err := f.root.publishGuardedVersion(t.Context(), guard, other)
	if err != nil || later.VersionID == first.VersionID || later.ParentVersionID != first.VersionID || later.Tree != first.Tree || later.HeadRevision != 3 {
		t.Fatalf("other publication = %+v, %v", later, err)
	}
	root, retryGuard := openCompetingWorkspacePublication(t, f, created.WorkspaceID)
	root.store.reconfigurationHook = func(point string) error {
		return errors.New("replay reached a publication checkpoint: " + point)
	}
	// A tree has no input ordering. Repeated input in a different order still
	// names the same intended publication.
	request.Files = []workspaceStagedFile{request.Files[1], request.Files[0]}
	receipt, err := root.publishGuardedVersion(t.Context(), retryGuard, request)
	if err != nil || receipt != first {
		t.Fatalf("original replay at head revision 3 = %+v, %v; want %+v", receipt, err, first)
	}
	for _, revision := range []int64{2, 3} {
		changed := request
		changed.ExpectedHeadRevision = revision
		if result, err := root.publishGuardedVersion(t.Context(), retryGuard, changed); errorCode(err) != contract.ErrorIdempotencyConflict || result != (workspaceVersionReceipt{}) {
			t.Fatalf("changed revision %d = %+v, %v; want idempotency conflict", revision, result, err)
		}
	}
	for _, tc := range []struct {
		name   string
		change func(*workspaceGuardedPublishRequest)
	}{
		{"writer", func(r *workspaceGuardedPublishRequest) { r.Writer = "different-writer" }},
		{"body", func(r *workspaceGuardedPublishRequest) { r.Files[0].Body = []byte("different") }},
		{"name", func(r *workspaceGuardedPublishRequest) { r.Files[0].Name = "other.txt" }},
		{"mode", func(r *workspaceGuardedPublishRequest) { r.Files[0].Mode = workspaceblob.Executable }},
		{"limits", func(r *workspaceGuardedPublishRequest) { r.Limits.Entries++ }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			changed := request
			changed.Files = append([]workspaceStagedFile(nil), request.Files...)
			tc.change(&changed)
			receipt, err := root.publishGuardedVersion(t.Context(), retryGuard, changed)
			if errorCode(err) != contract.ErrorIdempotencyConflict || receipt != (workspaceVersionReceipt{}) {
				t.Fatalf("changed request = %+v, %v; want idempotency conflict", receipt, err)
			}
		})
	}
	wrongOwner := request
	wrongOwner.Owner = "another-owner"
	if receipt, err := root.publishGuardedVersion(t.Context(), retryGuard, wrongOwner); errorCode(err) != contract.ErrorForbidden || receipt != (workspaceVersionReceipt{}) {
		t.Fatalf("wrong-owner replay = %+v, %v", receipt, err)
	}
	wrongScope := request
	wrongScope.AttemptScope = &AttemptCredentialScope{AttemptID: "missing-attempt"}
	if receipt, err := root.publishGuardedVersion(t.Context(), retryGuard, wrongScope); errorCode(err) != contract.ErrorUnauthorized || receipt != (workspaceVersionReceipt{}) {
		t.Fatalf("missing-attempt replay = %+v, %v", receipt, err)
	}
	assertWorkspacePublicationState(t, f, created.WorkspaceID, later.VersionID, 3, 3, 2)
	original, replayed, err := f.root.createEmpty(t.Context(), workspaceRequest())
	if err != nil || !replayed || original != created {
		t.Fatalf("W3 replay = %+v, %t, %v; want original creation", original, replayed, err)
	}
}

func TestWorkspacePublicationReceiptRollback(t *testing.T) {
	f, created, guard, request := newWorkspacePublicationFixture(t)
	injected := errors.New("rollback after version, head and receipt writes")
	f.store.reconfigurationHook = func(point string) error {
		if point == "workspace_publish_recorded" {
			return injected
		}
		return nil
	}
	receipt, err := f.root.publishGuardedVersion(t.Context(), guard, request)
	if !errors.Is(err, injected) || receipt != (workspaceVersionReceipt{}) {
		t.Fatalf("rollback = %+v, %v", receipt, err)
	}
	assertWorkspacePublicationState(t, f, created.WorkspaceID, created.VersionID, 1, 1, 0)

	// A canceled commit also leaves no receipt in this fixture, but the
	// caller must receive unknown because absence cannot prove rollback.
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	f.store.reconfigurationHook = func(point string) error {
		if point == "workspace_publish_recorded" {
			cancel()
		}
		return nil
	}
	receipt, err = f.root.publishGuardedVersion(ctx, guard, request)
	assertWorkspaceErrorReason(t, err, contract.ErrorUnavailable, "workspace_publish_outcome_unknown")
	if receipt != (workspaceVersionReceipt{}) {
		t.Fatalf("canceled commit returned %+v", receipt)
	}
	assertWorkspacePublicationState(t, f, created.WorkspaceID, created.VersionID, 1, 1, 0)
	f.store.reconfigurationHook = nil
	receipt, err = f.root.publishGuardedVersion(t.Context(), guard, request)
	if err != nil || receipt.ParentVersionID != created.VersionID || receipt.HeadRevision != 2 {
		t.Fatalf("same-key retry = %+v, %v", receipt, err)
	}
	assertWorkspacePublicationState(t, f, created.WorkspaceID, receipt.VersionID, 2, 2, 1)
}

func TestWorkspacePublicationReceiptRollbackThenHeadMoves(t *testing.T) {
	f, created, guard, request := newWorkspacePublicationFixture(t)
	injected := errors.New("confirmed pre-commit rollback")
	f.store.reconfigurationHook = func(point string) error {
		if point == "workspace_publish_recorded" {
			return injected
		}
		return nil
	}
	if receipt, err := f.root.publishGuardedVersion(t.Context(), guard, request); !errors.Is(err, injected) || receipt != (workspaceVersionReceipt{}) {
		t.Fatalf("rollback = %+v, %v", receipt, err)
	}
	assertWorkspacePublicationState(t, f, created.WorkspaceID, created.VersionID, 1, 1, 0)

	root, otherGuard := openCompetingWorkspacePublication(t, f, created.WorkspaceID)
	other := request
	other.IdempotencyKey = "other-writer"
	other.Writer = "other-writer"
	winner, err := root.publishGuardedVersion(t.Context(), otherGuard, other)
	if err != nil || winner.ParentVersionID != created.VersionID || winner.HeadRevision != 2 {
		t.Fatalf("other writer = %+v, %v", winner, err)
	}
	root.store.reconfigurationHook = func(point string) error {
		return errors.New("stale original request reached a publication checkpoint: " + point)
	}
	if receipt, err := root.publishGuardedVersion(t.Context(), otherGuard, request); errorCode(err) != contract.ErrorConflict || receipt != (workspaceVersionReceipt{}) {
		t.Fatalf("original retry after head moved = %+v, %v; want head conflict", receipt, err)
	}
	assertWorkspacePublicationState(t, f, created.WorkspaceID, winner.VersionID, 2, 2, 1)

	// Deliberately violate the caller contract by submitting changed intent
	// under the rolled-back key. There is no durable record of that key yet,
	// so the receipt table cannot identify it as a different previous request.
	root.store.reconfigurationHook = nil
	changed := request
	changed.ExpectedHeadRevision = 2
	later, err := root.publishGuardedVersion(t.Context(), otherGuard, changed)
	if err != nil || later.ParentVersionID != winner.VersionID || later.HeadRevision != 3 {
		t.Fatalf("changed submission without prior receipt = %+v, %v", later, err)
	}
	assertWorkspacePublicationState(t, f, created.WorkspaceID, later.VersionID, 3, 3, 2)

	// Model an uncertain original call resolving after that competing commit.
	// The same key now has a receipt, but its original expected revision differs.
	requestHash, err := request.publicationHash()
	if err != nil {
		t.Fatal(err)
	}
	expectedHead := workspaceHeadState{VersionID: created.VersionID, Revision: 1, ObjectFormat: created.ObjectFormat}
	receipt, err := f.root.settleWorkspacePublication(t.Context(), request, requestHash, expectedHead, later.Tree, nil, errors.New("uncertain original commit"))
	if errorCode(err) != contract.ErrorIdempotencyConflict || receipt != (workspaceVersionReceipt{}) {
		t.Fatalf("uncertain readback of changed intent = %+v, %v; want idempotency conflict", receipt, err)
	}
	assertWorkspacePublicationState(t, f, created.WorkspaceID, later.VersionID, 3, 3, 2)
}

func TestWorkspacePublicationReceiptRejectsWrongSuccessor(t *testing.T) {
	f, created, guard, request := newWorkspacePublicationFixture(t)
	lost := errors.New("lost publication reply with inconsistent receipt")
	f.store.reconfigurationHook = func(point string) error {
		if point != "workspace_publish_committed" {
			return nil
		}
		// Corrupt only the receipt revision in this synthetic database. Its
		// key and fingerprint still match, but the result is not the successor
		// of the original expected revision.
		result, err := f.store.db.ExecContext(t.Context(), `UPDATE workspace_publish_receipts SET head_revision=3
			WHERE workspace_id=? AND owner=? AND idempotency_key=?`, request.WorkspaceID, request.Owner, request.IdempotencyKey)
		if err != nil {
			t.Fatal(err)
		}
		if count, err := result.RowsAffected(); err != nil || count != 1 {
			t.Fatalf("corrupt receipt revision: rows=%d, err=%v", count, err)
		}
		return lost
	}
	receipt, err := f.root.publishGuardedVersion(t.Context(), guard, request)
	assertWorkspaceErrorReason(t, err, contract.ErrorUnavailable, "workspace_publish_outcome_unknown")
	if !errors.Is(err, lost) || receipt != (workspaceVersionReceipt{}) {
		t.Fatalf("wrong-successor readback = %+v, %v", receipt, err)
	}
	var versionID string
	if err := f.store.db.QueryRowContext(t.Context(), `SELECT version_id FROM workspace_refs WHERE workspace_id=? AND name='head'`, created.WorkspaceID).Scan(&versionID); err != nil {
		t.Fatal(err)
	}
	assertWorkspacePublicationState(t, f, created.WorkspaceID, versionID, 2, 2, 1)
	f.store.reconfigurationHook = nil
	if receipt, err := f.root.publishGuardedVersion(t.Context(), guard, request); errorCode(err) != contract.ErrorConflict || receipt != (workspaceVersionReceipt{}) {
		t.Fatalf("wrong-successor replay = %+v, %v; want inconsistent receipt conflict", receipt, err)
	}
	assertWorkspacePublicationState(t, f, created.WorkspaceID, versionID, 2, 2, 1)
}

func TestWorkspacePublicationReceiptLostReply(t *testing.T) {
	for _, readable := range []bool{true, false} {
		name := "readback_unavailable"
		if readable {
			name = "settled_with_concurrent_retry"
		}
		t.Run(name, func(t *testing.T) {
			f, created, guard, request := newWorkspacePublicationFixture(t)
			root, retryGuard := openCompetingWorkspacePublication(t, f, created.WorkspaceID)
			var held []*sql.Conn
			release := func() {
				for _, conn := range held {
					_ = conn.Close()
				}
				held = nil
			}
			defer release()
			lost := errors.New("lost publication reply after commit")
			var concurrent workspaceVersionReceipt
			f.store.reconfigurationHook = func(point string) error {
				if point != "workspace_publish_committed" {
					return nil
				}
				if readable {
					var err error
					concurrent, err = root.publishGuardedVersion(t.Context(), retryGuard, request)
					if err != nil {
						t.Fatal(err)
					}
				} else {
					for range readSnapshotLimit {
						conn, err := f.store.readDB.Conn(t.Context())
						if err != nil {
							t.Fatal(err)
						}
						held = append(held, conn)
					}
				}
				return lost
			}
			first, err := f.root.publishGuardedVersion(t.Context(), guard, request)
			if readable {
				if err != nil || first != concurrent || first.VersionID == "" {
					t.Fatalf("settlement = %+v, %v; concurrent replay = %+v", first, err, concurrent)
				}
			} else {
				assertWorkspaceErrorReason(t, err, contract.ErrorUnavailable, "workspace_publish_outcome_unknown")
				if !errors.Is(err, lost) || first != (workspaceVersionReceipt{}) {
					t.Fatalf("unknown settlement = %+v, %v", first, err)
				}
			}
			release()
			var versionID string
			if err := f.store.db.QueryRowContext(t.Context(), `SELECT version_id FROM workspace_refs WHERE workspace_id=? AND name='head'`, created.WorkspaceID).Scan(&versionID); err != nil {
				t.Fatal(err)
			}
			assertWorkspacePublicationState(t, f, created.WorkspaceID, versionID, 2, 2, 1)
			// The next publication can advance the head even though the original
			// caller has not received its result. The original intent still replays V2.
			other := request
			other.IdempotencyKey = "later-publication"
			other.ExpectedHeadRevision = 2
			later, err := root.publishGuardedVersion(t.Context(), retryGuard, other)
			if err != nil || later.ParentVersionID != versionID || later.HeadRevision != 3 {
				t.Fatalf("later publication = %+v, %v", later, err)
			}
			refreshed := request
			refreshed.ExpectedHeadRevision = 3
			if receipt, err := root.publishGuardedVersion(t.Context(), retryGuard, refreshed); errorCode(err) != contract.ErrorIdempotencyConflict || receipt != (workspaceVersionReceipt{}) {
				t.Fatalf("refreshed retry after lost reply = %+v, %v", receipt, err)
			}
			changed := request
			changed.Files = []workspaceStagedFile{{Name: "changed.txt", Mode: workspaceblob.File, Body: []byte("changed")}}
			if receipt, err := root.publishGuardedVersion(t.Context(), retryGuard, changed); errorCode(err) != contract.ErrorIdempotencyConflict || receipt != (workspaceVersionReceipt{}) {
				t.Fatalf("changed retry after lost reply = %+v, %v", receipt, err)
			}
			replayed, err := root.publishGuardedVersion(t.Context(), retryGuard, request)
			if err != nil || replayed.VersionID != versionID || replayed.ParentVersionID != created.VersionID || replayed.HeadRevision != 2 ||
				(readable && replayed != first) {
				t.Fatalf("later replay = %+v, %v", replayed, err)
			}
			assertWorkspacePublicationState(t, f, created.WorkspaceID, later.VersionID, 3, 3, 2)
		})
	}
}

func TestWorkspacePublicationReceiptConcurrentCommit(t *testing.T) {
	for _, mismatch := range []bool{false, true} {
		name := "same_input"
		if mismatch {
			name = "changed_input"
		}
		t.Run(name, func(t *testing.T) {
			f, created, guard, request := newWorkspacePublicationFixture(t)
			root, otherGuard := openCompetingWorkspacePublication(t, f, created.WorkspaceID)
			other := request
			if mismatch {
				other.Files = []workspaceStagedFile{{Name: "notes.txt", Mode: workspaceblob.File, Body: []byte("other")}}
			}
			var winner workspaceVersionReceipt
			f.store.reconfigurationHook = func(point string) error {
				if point == "workspace_publish_confirmed" {
					var err error
					winner, err = root.publishGuardedVersion(t.Context(), otherGuard, other)
					return err
				}
				return nil
			}
			result, err := f.root.publishGuardedVersion(t.Context(), guard, request)
			if winner.VersionID == "" || winner.ParentVersionID != created.VersionID || winner.HeadRevision != 2 {
				t.Fatalf("concurrent winner = %+v", winner)
			}
			if mismatch {
				if errorCode(err) != contract.ErrorIdempotencyConflict || result != (workspaceVersionReceipt{}) {
					t.Fatalf("losing changed request = %+v, %v", result, err)
				}
			} else if err != nil || result != winner {
				t.Fatalf("losing same request = %+v, %v; want %+v", result, err, winner)
			}
			assertWorkspacePublicationState(t, f, created.WorkspaceID, winner.VersionID, 2, 2, 1)
		})
	}
}

func TestWorkspacePublicationReceiptLegacyAbsence(t *testing.T) {
	f, created, guard, request := newWorkspacePublicationFixture(t)
	legacy := request
	legacy.IdempotencyKey = ""
	v2, err := f.root.publishGuardedVersion(t.Context(), guard, legacy)
	if err != nil || v2.HeadRevision != 2 {
		t.Fatalf("legacy publication = %+v, %v", v2, err)
	}
	assertWorkspacePublicationState(t, f, created.WorkspaceID, v2.VersionID, 2, 2, 0)
	// No receipt exists for the legacy version. The stale keyed call must not
	// infer a receipt from the identical tree and writer at the head.
	if receipt, err := f.root.publishGuardedVersion(t.Context(), guard, request); errorCode(err) != contract.ErrorConflict || receipt != (workspaceVersionReceipt{}) {
		t.Fatalf("keyed retry of legacy version = %+v, %v", receipt, err)
	}
	request.ExpectedHeadRevision = 2
	v3, err := f.root.publishGuardedVersion(t.Context(), guard, request)
	if err != nil || v3.VersionID == v2.VersionID || v3.ParentVersionID != v2.VersionID || v3.Tree != v2.Tree || v3.HeadRevision != 3 {
		t.Fatalf("new keyed publication after a legacy version = %+v, %v", v3, err)
	}
	assertWorkspacePublicationState(t, f, created.WorkspaceID, v3.VersionID, 3, 3, 1)
}

func TestWorkspacePublicationReceiptLegacySchema(t *testing.T) {
	store := openWorkspaceStore(t, filepath.Join(t.TempDir(), "l1.sqlite"))
	// Model the original unregistered schema before binding the root.
	if _, err := store.db.ExecContext(t.Context(), `DROP TABLE workspace_publish_receipts`); err != nil {
		t.Fatal(err)
	}
	root, err := store.openWorkspaceRoot(t.Context(), filepath.Join(t.TempDir(), "workspace-root"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { root.Close() })
	created, _, err := root.createEmpty(t.Context(), workspaceRequest())
	if err != nil {
		t.Fatal(err)
	}
	guard, err := root.acquireWorkspaceLifecycleGuard(created.WorkspaceID, workspaceLockShared)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { guard.Close() })
	request := workspaceGuardedPublishRequest{
		WorkspaceID:          created.WorkspaceID,
		Owner:                created.Owner,
		Writer:               created.Owner,
		IdempotencyKey:       workspaceRequest().IdempotencyKey,
		ExpectedHeadRevision: 1,
		Files:                []workspaceStagedFile{{Name: "notes.txt", Mode: workspaceblob.File, Body: []byte("notes")}},
		Limits:               workspacePublishLimits(),
	}
	checkpoints := 0
	store.reconfigurationHook = func(point string) error {
		checkpoints++
		return errors.New("keyed operation reached a publication checkpoint: " + point)
	}
	if receipt, err := root.publishGuardedVersion(t.Context(), guard, request); err == nil || errorCode(err) != contract.ErrorInternal || receipt != (workspaceVersionReceipt{}) || checkpoints != 0 {
		t.Fatalf("keyed operation without schema = %+v, %v, checkpoints=%d", receipt, err, checkpoints)
	}
	store.reconfigurationHook = nil
	request.IdempotencyKey = ""
	v2, err := root.publishGuardedVersion(t.Context(), guard, request)
	if err != nil || v2.ParentVersionID != created.VersionID || v2.HeadRevision != 2 {
		t.Fatalf("legacy operation without receipt schema = %+v, %v", v2, err)
	}
	original, replayed, err := root.createEmpty(t.Context(), workspaceRequest())
	if err != nil || !replayed || original != created {
		t.Fatalf("legacy W3 replay = %+v, %t, %v", original, replayed, err)
	}
}
