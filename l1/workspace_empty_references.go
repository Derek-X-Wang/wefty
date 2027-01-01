package l1

import (
	"context"
	"database/sql"
	"errors"

	"github.com/Derek-X-Wang/wefty/contract"
	"github.com/Derek-X-Wang/wefty/l1/internal/workspaceblob"
)

// workspaceEmptyReferenceRecord positively describes the complete reference
// set for an empty version: its root tree is the only object. A SQL NULL marker
// on a version means completeness is unknown, even for an empty tree.
// Only private empty creation writes the marker. There is no production reader
// or authority provider, and legacy versions are never backfilled here.
type workspaceEmptyReferenceRecord struct {
	WorkspaceID  string
	VersionID    string
	RootBinding  string
	ObjectFormat workspaceblob.ObjectFormat
	Tree         workspaceblob.Tree
}

// readGuardedEmptyReferences reads one exact version under the lifecycle guard,
// then verifies the sole object in that Workspace's locked directory. Success
// is a positive verification of empty; errors return no record. The guard
// establishes lifecycle scope only and grants no reader authority.
func (r *workspaceRoot) readGuardedEmptyReferences(ctx context.Context, guard *workspaceLifecycleGuard, workspaceID, versionID string) (workspaceEmptyReferenceRecord, error) {
	if r == nil || r.store == nil || r.dir == nil || r.binding == "" {
		return workspaceEmptyReferenceRecord{}, protocolError(contract.ErrorConflict, "Workspace root is not open")
	}
	if workspaceID == "" || versionID == "" {
		return workspaceEmptyReferenceRecord{}, protocolError(contract.ErrorInvalidRequest, "exact Workspace and version are required")
	}
	use, err := guard.beginUse(r, workspaceID, false, true)
	if err != nil {
		return workspaceEmptyReferenceRecord{}, err
	}
	defer use.release()

	var record workspaceEmptyReferenceRecord
	if err := r.store.withReadSnapshot(ctx, nil, func(ctx context.Context, reads readModel) error {
		var err error
		record, err = reads.workspaceEmptyReferences(ctx, workspaceID, versionID, r.binding)
		return err
	}); err != nil {
		return workspaceEmptyReferenceRecord{}, snapshotReadError(err, "read Workspace empty references")
	}
	files, err := use.openBlobStore(record.ObjectFormat)
	if err != nil {
		return workspaceEmptyReferenceRecord{}, err
	}
	entries, err := files.GetTree(record.Tree)
	if err := errors.Join(err, files.Close()); err != nil {
		return workspaceEmptyReferenceRecord{}, internalError(err, "verify Workspace empty tree")
	}
	if len(entries) != 0 {
		return workspaceEmptyReferenceRecord{}, protocolError(contract.ErrorConflict, "Workspace tree is not empty")
	}
	return record, nil
}

// Both the marker and complete root reference live on the selected version
// row. The database binding and the Workspace's object format are checked in
// the same snapshot. Neither the head nor any receipt participates in this read.
func (r *databaseReads) workspaceEmptyReferences(ctx context.Context, workspaceID, versionID, binding string) (workspaceEmptyReferenceRecord, error) {
	var record workspaceEmptyReferenceRecord
	err := r.q.QueryRowContext(ctx, `SELECT v.workspace_id, v.version_id, v.verified_empty_root_binding,
		w.object_format, v.tree_oid, v.tree_sha256, v.tree_bytes
		FROM workspace_versions v
		JOIN workspaces w ON w.workspace_id=v.workspace_id
		JOIN workspace_root_binding b ON b.singleton=1 AND b.binding=v.verified_empty_root_binding
		WHERE v.workspace_id=? AND v.version_id=? AND b.binding=? AND b.binding<>'' AND v.tree_bytes=0`,
		workspaceID, versionID, binding).Scan(&record.WorkspaceID, &record.VersionID, &record.RootBinding,
		&record.ObjectFormat, &record.Tree.OID, &record.Tree.SHA256, &record.Tree.Size)
	if errors.Is(err, sql.ErrNoRows) {
		return workspaceEmptyReferenceRecord{}, protocolError(contract.ErrorConflict, "Workspace version has no complete empty reference record for this root")
	}
	if err != nil {
		return workspaceEmptyReferenceRecord{}, internalError(err, "read Workspace empty reference record")
	}
	return record, nil
}
