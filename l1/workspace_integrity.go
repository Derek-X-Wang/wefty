package l1

import (
	"context"
	"database/sql"
	"errors"

	"github.com/Derek-X-Wang/wefty/contract"
	"github.com/Derek-X-Wang/wefty/l1/internal/workspaceblob"
)

// prepareGuardedVersionIntegrity is an unregistered integrity-only operation.
// Its caller must already hold the lifecycle guard and independently establish
// authority for the exact selection. The active use spans one metadata snapshot
// and a bounded, read-only object walk. The caller owns the guard and must close
// it when preparation ends. No bytes, references or release permit escape this
// operation; success describes integrity at the time of the protected read.
// Credential screening is a separate prerequisite. A release decision ordered
// with current Fabric+User read authority and revocation remains future work.
func (r *workspaceRoot) prepareGuardedVersionIntegrity(ctx context.Context, guard *workspaceLifecycleGuard, workspaceID, versionID string) error {
	return r.checkGuardedVersionReferences(ctx, guard, workspaceID, versionID, (*workspaceblob.Store).CheckCompleteTreeReferences)
}

// prepareGuardedVersionScreening is a private refusal prerequisite for manual
// transfer of one explicit version. The caller must hold the lifecycle guard
// and independently establish authority for the selection. A nil error means
// only that the bounded read completed without a recognized indicator or
// unsupported input. Future release must independently order current
// Fabric+User authority, exact selection and revocation. Return fixed reasons
// even for storage/guard errors.
func (r *workspaceRoot) prepareGuardedVersionScreening(ctx context.Context, guard *workspaceLifecycleGuard, workspaceID, versionID string) error {
	err := r.checkGuardedVersionReferences(ctx, guard, workspaceID, versionID, (*workspaceblob.Store).ScreenCompleteTreeReferences)
	if errors.Is(err, workspaceblob.ErrSuspectedCredential) {
		return workspaceblob.ErrSuspectedCredential
	}
	if err != nil {
		return workspaceblob.ErrScreeningIncomplete
	}
	return nil
}

func (r *workspaceRoot) checkGuardedVersionReferences(ctx context.Context, guard *workspaceLifecycleGuard, workspaceID, versionID string,
	check func(*workspaceblob.Store, workspaceblob.Tree, map[string]workspaceblob.ObjectRef, workspaceblob.ConfirmationLimits) error) (err error) {
	if r == nil || r.store == nil || r.dir == nil || r.binding == "" {
		return protocolError(contract.ErrorConflict, "Workspace root is not open")
	}
	if workspaceID == "" || versionID == "" {
		return protocolError(contract.ErrorInvalidRequest, "exact Workspace and version are required")
	}
	use, err := guard.beginUse(r, workspaceID, false, true)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, use.release()) }()
	var format workspaceblob.ObjectFormat
	var tree workspaceblob.Tree
	var refs map[string]workspaceblob.ObjectRef
	if err := r.store.withReadSnapshot(ctx, nil, func(ctx context.Context, reads readModel) error {
		var err error
		format, tree, refs, err = reads.workspaceIntegrityReferences(ctx, workspaceID, versionID, r.binding)
		return err
	}); err != nil {
		return snapshotReadError(err, "read Workspace integrity references")
	}
	files, err := use.openBlobStore(format)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, files.Close()) }()
	if err := check(files, tree, refs, workspaceReferenceLimits()); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return use.verifyIdentity(r, workspaceID, false)
}

// Choose the reference reader by the size of the exact version's root tree in
// the same snapshot. Zero size alone proves nothing: the existing empty reader
// must find its marker. With the current schema, mixed proof kinds are refused
// even if an invalid row bypassed the schema constraint. Never try the other
// reader on failure, and never consult the head or a publication receipt.
func (r *databaseReads) workspaceIntegrityReferences(ctx context.Context, workspaceID, versionID, binding string) (workspaceblob.ObjectFormat, workspaceblob.Tree, map[string]workspaceblob.ObjectRef, error) {
	supported, err := r.workspaceReferenceSchema(ctx)
	if err != nil {
		return "", workspaceblob.Tree{}, nil, err
	}
	query := `SELECT tree_bytes FROM workspace_versions WHERE workspace_id=? AND version_id=?`
	if supported {
		query += ` AND (tree_bytes>0 OR verified_nonempty_references IS NULL)`
	}
	var treeBytes int64
	err = r.q.QueryRowContext(ctx, query, workspaceID, versionID).Scan(&treeBytes)
	if errors.Is(err, sql.ErrNoRows) {
		return "", workspaceblob.Tree{}, nil, protocolError(contract.ErrorConflict, "Workspace version has no exact integrity selection")
	}
	if err != nil {
		return "", workspaceblob.Tree{}, nil, internalError(err, "read Workspace integrity selection")
	}
	if treeBytes == 0 {
		record, err := r.workspaceEmptyReferences(ctx, workspaceID, versionID, binding)
		return record.ObjectFormat, record.Tree, nil, err
	}
	if !supported || treeBytes < 0 {
		return "", workspaceblob.Tree{}, nil, protocolError(contract.ErrorConflict, "Workspace version has no complete nonempty reference record")
	}
	record, err := r.workspaceNonemptyReferences(ctx, workspaceID, versionID, binding)
	return record.ObjectFormat, record.Tree, record.References, err
}
