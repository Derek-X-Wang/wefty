package l1

import (
	"context"

	"github.com/Derek-X-Wang/wefty/contract"
	"github.com/Derek-X-Wang/wefty/fabric"
	"github.com/Derek-X-Wang/wefty/l1/internal/workspaceblob"
)

// workspaceManualTransferScope fixes the authenticated person (including the
// device evidence) and the explicit version for one private preparation.
type workspaceManualTransferScope struct {
	fabricID, userID, deviceID string
	workspaceID, versionID     string
}

// workspaceManualTransferAuthority is an observation from one decision read.
// Ownership provenance must establish the source's authenticated ownership
// under the product's ownership rule; a stored owner string, history entry or
// publication receipt is insufficient. A replaced provenance must have a new
// identity that cannot revive an earlier observation.
// The change marker must advance on every relevant authority change, including
// revoke/regrant, and never be reused within the provenance's lifetime.
type workspaceManualTransferAuthority struct {
	scope                      workspaceManualTransferScope
	readerTrust                fabric.PersonIdentityTrust
	ownerFabricID, ownerUserID string
	ownershipProvenance        string
	changeMarker               uint64
	readNow                    bool
}

// workspaceManualTransferAuthorizer must be supplied by the server, using the
// authenticated caller and fresh authority facts from the supplied transaction
// reads. No caller-supplied grants, cached decisions, other snapshots, external
// I/O or retained read model are allowed. All changes affecting these facts
// (including revocation, removal intent and provenance changes) must serialize
// through the same Store's SQLite write fence. L1 has no such provider today.
type workspaceManualTransferAuthorizer interface {
	manualTransferAuthority(context.Context, readModel, workspaceManualTransferScope) (workspaceManualTransferAuthority, error)
}

// checkManualTransfer is private and unregistered. It owns the entire guard
// lifetime and observes authority before opening protected objects. Screening
// already performs the complete bounded integrity walk. A second, serialized
// check after preparation requires unchanged authority and exact version
// metadata, even if the head has advanced. The observations never escape this
// invocation. Nil describes only the decision at the final write fence; a
// future handoff must be integrated at that boundary within the same request,
// with private prepared content and no storage lock held into external I/O.
// Both the SQLite transaction and lifecycle guard end before return. This
// slice produces no bytes, token, receipt or external handoff.
func (r *workspaceRoot) checkManualTransfer(ctx context.Context, reader fabric.Identity, workspaceID, versionID string, authorizer workspaceManualTransferAuthorizer) (err error) {
	if r == nil || r.store == nil || r.dir == nil || r.binding == "" || authorizer == nil ||
		reader.Kind != "" || validatePersonIdentity(reader) != nil || workspaceID == "" || versionID == "" {
		return manualTransferAuthorityRefused()
	}
	scope := workspaceManualTransferScope{
		fabricID: reader.FabricID, userID: reader.UserID, deviceID: reader.DeviceID,
		workspaceID: workspaceID, versionID: versionID,
	}
	guard, err := r.acquireWorkspaceLifecycleGuard(workspaceID, workspaceLockShared)
	if err != nil {
		return manualTransferAuthorityRefused()
	}
	defer func() {
		if closeErr := guard.Close(); closeErr != nil {
			err = workspaceblob.ErrScreeningIncomplete
		}
	}()
	use, err := guard.beginUse(r, workspaceID, false, true)
	if err != nil {
		return manualTransferAuthorityRefused()
	}
	defer func() {
		if releaseErr := use.release(); releaseErr != nil {
			err = workspaceblob.ErrScreeningIncomplete
		}
	}()

	before, err := r.observeManualTransferAuthority(ctx, use, scope, authorizer, nil)
	if err != nil {
		return err
	}
	if err := r.prepareGuardedVersionScreening(ctx, guard, workspaceID, versionID); err != nil {
		return err
	}
	if err := r.store.reconfigurationCheckpoint("workspace_manual_transfer_prepared"); err != nil {
		return workspaceblob.ErrScreeningIncomplete
	}
	if err := use.verifyIdentity(r, workspaceID, false); err != nil {
		return workspaceblob.ErrScreeningIncomplete
	}
	if _, err := r.observeManualTransferAuthority(ctx, use, scope, authorizer, &before); err != nil || ctx.Err() != nil {
		return manualTransferAuthorityRefused()
	}
	return nil
}

// Both observations use the existing immediate write transaction, so a
// committed authority change cannot be hidden behind a stale read snapshot.
// Only immutable version metadata is inspected here; the object walk runs
// outside the transaction under the same participating lifecycle guard.
type workspaceManualTransferObservation struct {
	authority workspaceManualTransferAuthority
	version   workspaceVersionRecord
}

func (r *workspaceRoot) observeManualTransferAuthority(ctx context.Context, use *workspaceGuardUse, scope workspaceManualTransferScope, authorizer workspaceManualTransferAuthorizer, expected *workspaceManualTransferObservation) (observation workspaceManualTransferObservation, err error) {
	write, err := r.store.beginWriteTransaction(ctx, nil)
	if err != nil {
		return workspaceManualTransferObservation{}, manualTransferAuthorityRefused()
	}
	// There is no durable decision to commit. Discard even incidental write
	// door bookkeeping, and require the fence to have ended successfully.
	defer func() {
		if rollbackErr := write.rollback(); rollbackErr != nil {
			observation, err = workspaceManualTransferObservation{}, manualTransferAuthorityRefused()
		}
	}()
	if err := use.stillActiveFor(r, scope.workspaceID, false); err != nil {
		return workspaceManualTransferObservation{}, manualTransferAuthorityRefused()
	}
	reads := write.decisionReads()
	facts, err := authorizer.manualTransferAuthority(write.ctx, reads, scope)
	if err != nil || facts.scope != scope || facts.readerTrust != fabric.PersonIdentityAuthenticated || !facts.readNow ||
		facts.ownerFabricID != scope.fabricID || facts.ownerUserID != scope.userID ||
		!validWorkspaceText(facts.ownershipProvenance) || facts.changeMarker == 0 {
		return workspaceManualTransferObservation{}, manualTransferAuthorityRefused()
	}
	binding, _, err := reads.workspaceRootBinding(write.ctx)
	if err != nil || binding != r.binding {
		return workspaceManualTransferObservation{}, manualTransferAuthorityRefused()
	}
	version, found, err := reads.workspaceVersionRecord(write.ctx, scope.workspaceID, scope.versionID)
	if err != nil || !found || version.WorkspaceID != scope.workspaceID || version.VersionID != scope.versionID {
		return workspaceManualTransferObservation{}, manualTransferAuthorityRefused()
	}
	observation = workspaceManualTransferObservation{authority: facts, version: version}
	if (expected != nil && observation != *expected) || write.ctx.Err() != nil {
		return workspaceManualTransferObservation{}, manualTransferAuthorityRefused()
	}
	return observation, nil
}

func manualTransferAuthorityRefused() error {
	return protocolError(contract.ErrorForbidden, "Workspace manual transfer authority is unavailable or changed")
}
