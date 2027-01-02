package l1

import (
	"context"
	"database/sql"
	"errors"
	"testing"

	"github.com/Derek-X-Wang/wefty/contract"
	"github.com/Derek-X-Wang/wefty/fabric"
	"github.com/Derek-X-Wang/wefty/l1/internal/workspaceblob"
)

// This fixture owns all identity and authority facts. It is deliberately not
// an implementation of Workspace authority or a new authority schema.
type manualTransferTestAuthorizer struct {
	t     *testing.T
	facts workspaceManualTransferAuthority
	calls int
	err   error
}

func (a *manualTransferTestAuthorizer) manualTransferAuthority(ctx context.Context, reads readModel, scope workspaceManualTransferScope) (workspaceManualTransferAuthority, error) {
	a.t.Helper()
	a.calls++
	// The real boundary must pass transaction-owned reads on both visits.
	decision, ok := reads.(*databaseReads)
	if !ok {
		a.t.Fatal("missing transaction read model")
	}
	if _, ok := decision.q.(*sql.Tx); !ok {
		a.t.Fatal("authority facts requested outside a transaction")
	}
	if _, found, err := reads.workspaceVersionRecord(ctx, scope.workspaceID, scope.versionID); err != nil || !found {
		return workspaceManualTransferAuthority{}, errors.New("fixture selection unavailable")
	}
	return a.facts, a.err
}

func manualTransferTestFacts(t *testing.T, workspaceID, versionID string) (fabric.Identity, *manualTransferTestAuthorizer) {
	t.Helper()
	reader := fabric.Identity{FabricID: "test-fabric", UserID: "test-user", DeviceID: "test-device"}
	return reader, &manualTransferTestAuthorizer{t: t, facts: workspaceManualTransferAuthority{
		scope: workspaceManualTransferScope{
			fabricID: reader.FabricID, userID: reader.UserID, deviceID: reader.DeviceID,
			workspaceID: workspaceID, versionID: versionID,
		},
		readerTrust: fabric.PersonIdentityAuthenticated, ownerFabricID: reader.FabricID, ownerUserID: reader.UserID,
		ownershipProvenance: "test-ownership", changeMarker: 1, readNow: true,
	}}
}

func TestWorkspaceManualTransferAuthorityOrdering(t *testing.T) {
	f := newWorkspaceFixture(t)
	created, _, err := f.root.createEmpty(t.Context(), workspaceRequest())
	if err != nil {
		t.Fatal(err)
	}
	reader, authorizer := manualTransferTestFacts(t, created.WorkspaceID, created.VersionID)
	competitor, err := openTestStore(t, f.database, StoreOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer competitor.Close()
	// Simulate changes to fixture-owned facts while holding the same real
	// SQLite write fence a future authority writer would need. No grant is
	// stored in the database or derived from Workspace owner strings.
	changeFacts := func(update func(*workspaceManualTransferAuthority)) {
		t.Helper()
		write, err := competitor.beginWriteTransaction(t.Context(), nil)
		if err != nil {
			t.Fatal(err)
		}
		defer write.rollback()
		update(&authorizer.facts)
		if err := write.commit(); err != nil {
			t.Fatal(err)
		}
	}
	change := func(readNow bool) {
		changeFacts(func(facts *workspaceManualTransferAuthority) {
			facts.changeMarker++
			facts.readNow = readNow
		})
	}
	checks := 0
	var duringPreparation func()
	f.store.reconfigurationHook = func(point string) error {
		if point == "workspace_manual_transfer_prepared" {
			checks++
			if err := f.root.withExclusiveWorkspaceGuard(created.WorkspaceID, func(*workspaceLifecycleGuard) error { return nil }); errorCode(err) != contract.ErrorUnavailable {
				t.Fatalf("preparation lost lifecycle protection: %v", err)
			}
			if duringPreparation != nil {
				duringPreparation()
			}
		}
		return nil
	}
	check := func(want contract.ErrorCode, wantCalls, wantChecks int) {
		t.Helper()
		authorizer.calls, checks = 0, 0
		err := f.root.checkManualTransfer(t.Context(), reader, created.WorkspaceID, created.VersionID, authorizer)
		if (want == "" && err != nil) || (want != "" && errorCode(err) != want) || authorizer.calls != wantCalls || checks != wantChecks {
			t.Fatalf("decision = %v, authority calls = %d, preparations = %d; want %q, %d, %d", err, authorizer.calls, checks, want, wantCalls, wantChecks)
		}
		if err := f.root.withExclusiveWorkspaceGuard(created.WorkspaceID, func(*workspaceLifecycleGuard) error { return nil }); err != nil {
			t.Fatalf("guard remained held after decision: %v", err)
		}
	}
	change(false)
	check(contract.ErrorForbidden, 1, 0)
	change(true)
	duringPreparation = func() { change(false) }
	check(contract.ErrorForbidden, 2, 1)
	change(true)
	duringPreparation = func() { change(false); change(true) }
	check(contract.ErrorForbidden, 2, 1)
	duringPreparation = func() {
		changeFacts(func(facts *workspaceManualTransferAuthority) {
			facts.ownershipProvenance = "replacement-ownership"
		})
	}
	check(contract.ErrorForbidden, 2, 1)
	duringPreparation = nil
	check("", 2, 1) // regrant can pass only with a new preparation
	change(false)
	check(contract.ErrorForbidden, 1, 0) // a later request must check again
}

func TestWorkspaceManualTransferExactSelectionAndRefusals(t *testing.T) {
	f, created, guard, request := newWorkspacePublicationFixture(t)
	first, err := f.root.publishGuardedVersion(t.Context(), guard, request)
	if err != nil {
		t.Fatal(err)
	}
	if err := guard.Close(); err != nil {
		t.Fatal(err)
	}
	reader, authorizer := manualTransferTestFacts(t, created.WorkspaceID, first.VersionID)
	// Move the head between screening and the final decision using a real
	// competing publication under a shared guard. A credential-like name in
	// the newer version must not affect the selected older version.
	var later workspaceVersionReceipt
	f.store.reconfigurationHook = func(point string) error {
		if point != "workspace_manual_transfer_prepared" {
			return nil
		}
		otherRoot, otherGuard := openCompetingWorkspacePublication(t, f, created.WorkspaceID)
		defer otherGuard.Close()
		request.ExpectedHeadRevision = first.HeadRevision
		request.IdempotencyKey = "later"
		request.Files = []workspaceStagedFile{{Name: ".env", Mode: workspaceblob.File, Body: []byte("fixture")}}
		var err error
		later, err = otherRoot.publishGuardedVersion(t.Context(), otherGuard, request)
		return err
	}
	if err := f.root.checkManualTransfer(t.Context(), reader, created.WorkspaceID, first.VersionID, authorizer); err != nil || later.VersionID == "" || later.VersionID == first.VersionID {
		t.Fatalf("older exact version decision = %v, new head = %q", err, later.VersionID)
	}
	f.store.reconfigurationHook = nil
	authorizer.facts.scope.versionID = later.VersionID
	authorizer.calls = 0
	if err := f.root.checkManualTransfer(t.Context(), reader, created.WorkspaceID, later.VersionID, authorizer); err != workspaceblob.ErrSuspectedCredential || authorizer.calls != 1 {
		t.Fatalf("explicit newer version screening = %v", err)
	}
	authorizer.facts.scope.versionID = first.VersionID
	base := authorizer.facts
	for _, tt := range []struct {
		name   string
		change func(*workspaceManualTransferAuthority)
	}{
		{"different Fabric", func(f *workspaceManualTransferAuthority) { f.scope.fabricID = "other" }},
		{"different User", func(f *workspaceManualTransferAuthority) { f.scope.userID = "other" }},
		{"different device", func(f *workspaceManualTransferAuthority) { f.scope.deviceID = "other" }},
		{"different Workspace", func(f *workspaceManualTransferAuthority) { f.scope.workspaceID = "other" }},
		{"different version", func(f *workspaceManualTransferAuthority) { f.scope.versionID = later.VersionID }},
		{"untrusted reader", func(f *workspaceManualTransferAuthority) { f.readerTrust = fabric.PersonIdentitySelfAsserted }},
		{"different owner", func(f *workspaceManualTransferAuthority) { f.ownerUserID = "other" }},
		{"missing provenance", func(f *workspaceManualTransferAuthority) { f.ownershipProvenance = "" }},
		{"missing change marker", func(f *workspaceManualTransferAuthority) { f.changeMarker = 0 }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			authorizer.t = t
			authorizer.facts = base
			tt.change(&authorizer.facts)
			if err := f.root.checkManualTransfer(t.Context(), reader, created.WorkspaceID, first.VersionID, authorizer); errorCode(err) != contract.ErrorForbidden {
				t.Fatalf("unverified decision = %v", err)
			}
		})
	}
	authorizer.t = t
	authorizer.facts = base
	if err := f.root.checkManualTransfer(t.Context(), reader, created.WorkspaceID, "", authorizer); errorCode(err) != contract.ErrorForbidden {
		t.Fatalf("implicit version decision = %v", err)
	}
	if err := f.root.checkManualTransfer(t.Context(), reader, created.WorkspaceID, "missing-version", authorizer); errorCode(err) != contract.ErrorForbidden {
		t.Fatalf("missing version decision = %v", err)
	}
	if err := f.root.checkManualTransfer(t.Context(), reader, created.WorkspaceID, first.VersionID, nil); errorCode(err) != contract.ErrorForbidden {
		t.Fatalf("absent authority decision = %v", err)
	}
	authorizer.err = errors.New("unavailable fixture authority")
	if err := f.root.checkManualTransfer(t.Context(), reader, created.WorkspaceID, first.VersionID, authorizer); errorCode(err) != contract.ErrorForbidden {
		t.Fatalf("unavailable authority decision = %v", err)
	}
}
