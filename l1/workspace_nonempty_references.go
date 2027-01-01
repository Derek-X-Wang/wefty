package l1

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"maps"
	"slices"

	"github.com/Derek-X-Wang/wefty/contract"
	"github.com/Derek-X-Wang/wefty/l1/internal/workspaceblob"
	"github.com/Derek-X-Wang/wefty/l1/internal/workspacefile"
)

// These are private candidate limits, independent of a publisher's requested
// confirmation limits. They bound the record and the read-side tree walk.
const workspaceReferenceRecordBytes = 256 << 10

func workspaceReferenceLimits() workspaceblob.ConfirmationLimits {
	return workspaceblob.ConfirmationLimits{
		Depth: 16, Objects: 1025, Entries: 4096, RawBytes: 64 << 20, StoredBytes: 128 << 20,
	}
}

func boundedWorkspaceReferenceLimits(limits workspaceblob.ConfirmationLimits) workspaceblob.ConfirmationLimits {
	cap := workspaceReferenceLimits()
	return workspaceblob.ConfirmationLimits{
		Depth: min(limits.Depth, cap.Depth), Objects: min(limits.Objects, cap.Objects),
		Entries: min(limits.Entries, cap.Entries), RawBytes: min(limits.RawBytes, cap.RawBytes),
		StoredBytes: min(limits.StoredBytes, cap.StoredBytes),
	}
}

// workspaceReferenceSchema recognizes only the private version layouts used
// previously and by this candidate. It never alters a database.
func (r *databaseReads) workspaceReferenceSchema(ctx context.Context) (bool, error) {
	columns, err := sqliteTableColumns(ctx, r.q, "workspace_versions")
	if err != nil {
		return false, internalError(err, "inspect Workspace reference schema")
	}
	legacy := []string{"workspace_id", "version_id", "parent_version_id", "tree_oid", "tree_sha256", "tree_bytes", "writer", "created_ns"}
	empty := append(legacy, "verified_empty_root_binding")
	if slices.Equal(columns, legacy) || slices.Equal(columns, empty) {
		return false, nil
	}
	if slices.Equal(columns, append(empty, "verified_nonempty_references")) {
		return true, nil
	}
	return false, protocolError(contract.ErrorConflict, "unsupported Workspace reference schema")
}

// The record is bound to the exact version, root and object format, including
// all tree and blob child references that passed confirmation. A NULL record
// is unknown; the verified-empty marker is a separate existing proof.
type workspaceNonemptyReferenceRecord struct {
	WorkspaceID  string
	VersionID    string
	RootBinding  string
	ObjectFormat workspaceblob.ObjectFormat
	Tree         workspaceblob.Tree
	ChildCount   int
	References   map[string]workspaceblob.ObjectRef
}

func (record workspaceNonemptyReferenceRecord) encode() ([]byte, error) {
	limits := workspaceReferenceLimits()
	if record.ObjectFormat.ValidateReference(workspaceblob.ObjectRef(record.Tree)) != nil || record.Tree.Size <= 0 || record.Tree.Size > limits.RawBytes || record.ChildCount != len(record.References) ||
		record.ChildCount < 1 || record.ChildCount >= limits.Objects {
		return nil, protocolError(contract.ErrorConflict, "invalid or oversized Workspace reference record")
	}
	remaining := limits.RawBytes - record.Tree.Size
	for oid, ref := range record.References {
		if oid != ref.OID || oid == record.Tree.OID || record.ObjectFormat.ValidateReference(ref) != nil || ref.Size > remaining {
			return nil, protocolError(contract.ErrorConflict, "inconsistent Workspace child reference")
		}
		remaining -= ref.Size
	}
	data, err := json.Marshal(record)
	if err != nil {
		return nil, internalError(err, "encode Workspace reference record")
	}
	if len(data) > workspaceReferenceRecordBytes {
		return nil, protocolError(contract.ErrorConflict, "oversized Workspace reference record")
	}
	return data, nil
}

// Read the version and its record in one exact snapshot. The length predicate
// prevents scanning an oversized blob into Go. The record has a canonical
// encoding, so unknown fields, duplicates and missing fields are refused.
func (r *databaseReads) workspaceNonemptyReferences(ctx context.Context, workspaceID, versionID, binding string) (workspaceNonemptyReferenceRecord, error) {
	var record, expected workspaceNonemptyReferenceRecord
	var data []byte
	err := r.q.QueryRowContext(ctx, `SELECT v.workspace_id, v.version_id, b.binding, w.object_format,
		v.tree_oid, v.tree_sha256, v.tree_bytes,
		CASE WHEN typeof(v.verified_nonempty_references)='blob' AND length(v.verified_nonempty_references)<=?
		THEN v.verified_nonempty_references END
		FROM workspace_versions v JOIN workspaces w ON w.workspace_id=v.workspace_id
		JOIN workspace_root_binding b ON b.singleton=1
		WHERE v.workspace_id=? AND v.version_id=? AND b.binding=? AND b.binding<>''
		AND v.tree_bytes>0 AND v.verified_empty_root_binding IS NULL`,
		workspaceReferenceRecordBytes, workspaceID, versionID, binding).Scan(&expected.WorkspaceID, &expected.VersionID,
		&expected.RootBinding, &expected.ObjectFormat, &expected.Tree.OID, &expected.Tree.SHA256, &expected.Tree.Size, &data)
	if errors.Is(err, sql.ErrNoRows) || err == nil && len(data) == 0 {
		return record, protocolError(contract.ErrorConflict, "Workspace version has no complete nonempty reference record for this root")
	}
	if err != nil {
		return record, internalError(err, "read Workspace nonempty reference record")
	}
	if err := json.Unmarshal(data, &record); err != nil {
		return workspaceNonemptyReferenceRecord{}, internalError(err, "decode Workspace reference record")
	}
	if record.WorkspaceID != expected.WorkspaceID || record.VersionID != expected.VersionID || record.RootBinding != expected.RootBinding ||
		record.ObjectFormat != expected.ObjectFormat || record.Tree != expected.Tree ||
		(record.ObjectFormat != workspaceblob.SHA1 && record.ObjectFormat != workspaceblob.SHA256) {
		return workspaceNonemptyReferenceRecord{}, protocolError(contract.ErrorConflict, "Workspace reference record scope differs from version")
	}
	encoded, err := record.encode()
	if err != nil {
		return workspaceNonemptyReferenceRecord{}, err
	}
	if !bytes.Equal(data, encoded) {
		return workspaceNonemptyReferenceRecord{}, protocolError(contract.ErrorConflict, "unsupported Workspace reference record encoding")
	}
	return record, nil
}

// Publication settlement must see the same complete record that confirmation
// produced, even if a concurrent caller committed the same keyed publication.
func checkWorkspacePublicationReferences(ctx context.Context, reads readModel, receipt workspaceVersionReceipt, binding string, refs map[string]workspaceblob.ObjectRef) error {
	if len(refs) == 0 {
		return nil // legacy or empty publication
	}
	supported, err := reads.workspaceReferenceSchema(ctx)
	if err != nil {
		return err
	}
	if !supported {
		return protocolError(contract.ErrorConflict, "Workspace publication reference schema changed")
	}
	record, err := reads.workspaceNonemptyReferences(ctx, receipt.WorkspaceID, receipt.VersionID, binding)
	if err != nil {
		return err
	}
	if record.Tree != receipt.Tree || record.ObjectFormat != receipt.ObjectFormat || !maps.Equal(record.References, refs) {
		return protocolError(contract.ErrorConflict, "Workspace publication reference record differs from confirmation")
	}
	return nil
}

// readGuardedVersionFile is private and unregistered. The caller still needs
// independent authority for the exact selection. Keep the lifecycle use pinned
// across the metadata snapshot and verified point read.
func (r *workspaceRoot) readGuardedVersionFile(ctx context.Context, guard *workspaceLifecycleGuard, workspaceID, versionID string, components []string) ([]byte, error) {
	if r == nil || r.store == nil || r.dir == nil || r.binding == "" {
		return nil, protocolError(contract.ErrorConflict, "Workspace root is not open")
	}
	if workspaceID == "" || versionID == "" {
		return nil, protocolError(contract.ErrorInvalidRequest, "exact Workspace and version are required")
	}
	use, err := guard.beginUse(r, workspaceID, false, true)
	if err != nil {
		return nil, err
	}
	defer use.release()
	var record workspaceNonemptyReferenceRecord
	if err := r.store.withReadSnapshot(ctx, nil, func(ctx context.Context, reads readModel) error {
		supported, err := reads.workspaceReferenceSchema(ctx)
		if err != nil {
			return err
		}
		if !supported {
			return protocolError(contract.ErrorConflict, "Workspace schema has no nonempty reference records")
		}
		record, err = reads.workspaceNonemptyReferences(ctx, workspaceID, versionID, r.binding)
		return err
	}); err != nil {
		return nil, snapshotReadError(err, "read Workspace version references")
	}
	files, err := use.openBlobStore(record.ObjectFormat)
	if err != nil {
		return nil, err
	}
	if err := files.CheckTreeReferences(record.Tree, record.References, workspaceReferenceLimits()); err != nil {
		return nil, errors.Join(err, files.Close())
	}
	body, err := workspacefile.ReadFile(files, record.Tree, record.References, components)
	if err := errors.Join(err, files.Close()); err != nil {
		return nil, err
	}
	return body, nil
}
