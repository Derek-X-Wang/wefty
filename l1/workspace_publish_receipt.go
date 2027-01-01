package l1

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"slices"

	"github.com/Derek-X-Wang/wefty/contract"
	"github.com/Derek-X-Wang/wefty/l1/internal/workspaceblob"
)

// publicationHash binds the original expected head revision, intended tree,
// writer, confirmation limits and resolved Attempt scope to the publication
// key. The Workspace and owner select the key's namespace. File order has no
// meaning in a tree. Use raw filename bytes so JSON cannot collapse distinct
// non-UTF-8 names. As with staging, the caller keeps the input stable until
// the operation returns.
func (request workspaceGuardedPublishRequest) publicationHash() (string, error) {
	if request.IdempotencyKey == "" {
		return "", nil
	}
	type fileInput struct {
		Name   []byte                 `json:"name"`
		Mode   workspaceblob.TreeMode `json:"mode"`
		SHA256 [sha256.Size]byte      `json:"sha256"`
	}
	files := make([]fileInput, 0, len(request.Files))
	for _, file := range request.Files {
		files = append(files, fileInput{Name: []byte(file.Name), Mode: file.Mode, SHA256: sha256.Sum256(file.Body)})
	}
	slices.SortFunc(files, func(a, b fileInput) int { return bytes.Compare(a.Name, b.Name) })
	payload, err := json.Marshal(struct {
		ExpectedHeadRevision int64                            `json:"expected_head_revision"`
		Writer               string                           `json:"writer"`
		Files                []fileInput                      `json:"files"`
		Limits               workspaceblob.ConfirmationLimits `json:"limits"`
		AttemptScope         *AttemptCredentialScope          `json:"attempt_scope"`
	}{ExpectedHeadRevision: request.ExpectedHeadRevision, Writer: request.Writer, Files: files, Limits: request.Limits, AttemptScope: request.AttemptScope})
	if err != nil {
		return "", internalError(err, "encode Workspace publication request")
	}
	sum := sha256.Sum256(payload)
	return hex.EncodeToString(sum[:]), nil
}

// workspacePublication is used only after checking Workspace and caller
// authority. The key and hash are the sole evidence of a prior publication.
// A missing receipt table or an inconsistent receipt is an error, never an
// invitation to infer a result from the head or a matching tree.
func (r *databaseReads) workspacePublication(ctx context.Context, request workspaceGuardedPublishRequest, requestHash string, format workspaceblob.ObjectFormat) (workspaceVersionReceipt, bool, error) {
	var storedHash, versionID, storedFormat string
	var revision int64
	err := r.q.QueryRowContext(ctx, `SELECT request_hash, version_id, head_revision, object_format
		FROM workspace_publish_receipts WHERE workspace_id=? AND owner=? AND idempotency_key=?`,
		request.WorkspaceID, request.Owner, request.IdempotencyKey).Scan(&storedHash, &versionID, &revision, &storedFormat)
	if errors.Is(err, sql.ErrNoRows) {
		return workspaceVersionReceipt{}, false, nil
	}
	if err != nil {
		return workspaceVersionReceipt{}, false, internalError(err, "read Workspace publication receipt")
	}
	if storedHash != requestHash {
		return workspaceVersionReceipt{}, false, protocolError(contract.ErrorIdempotencyConflict, "Workspace publication key was already used with a different request")
	}
	version, found, err := r.workspaceVersionRecord(ctx, request.WorkspaceID, versionID)
	if err != nil {
		return workspaceVersionReceipt{}, false, err
	}
	if !found || versionID == "" || version.ParentVersionID == "" || version.Writer != request.Writer ||
		revision < 2 || revision-1 != request.ExpectedHeadRevision || storedFormat != string(format) {
		return workspaceVersionReceipt{}, false, protocolError(contract.ErrorConflict, "inconsistent Workspace publication receipt")
	}
	// Old layouts retain their original receipt semantics. On the new layout,
	// a nonempty publication must still have its exact record; a replay never
	// recreates missing metadata from the request or the head.
	supported, err := r.workspaceReferenceSchema(ctx)
	if err != nil {
		return workspaceVersionReceipt{}, false, err
	}
	if supported && version.Tree.Size > 0 {
		binding, _, err := r.workspaceRootBinding(ctx)
		if err != nil {
			return workspaceVersionReceipt{}, false, err
		}
		if _, err := r.workspaceNonemptyReferences(ctx, version.WorkspaceID, version.VersionID, binding); err != nil {
			return workspaceVersionReceipt{}, false, err
		}
	}
	return workspaceVersionReceipt{
		WorkspaceID:     version.WorkspaceID,
		VersionID:       version.VersionID,
		ParentVersionID: version.ParentVersionID,
		ObjectFormat:    format,
		Tree:            version.Tree,
		Writer:          version.Writer,
		HeadRevision:    revision,
		CreatedAt:       version.CreatedAt,
	}, true, nil
}

// settleWorkspacePublication runs only after authority was checked inside the
// write transaction. A same-key concurrent winner with the same intended
// inputs (including the original expected revision and resolved Attempt scope)
// can settle this call too. Its returned version must agree with the parent
// and tree this transaction tried to publish.
// Absence after a failed commit does not establish rollback; the same key is
// required with the original request for any later retry.
func (r *workspaceRoot) settleWorkspacePublication(ctx context.Context, request workspaceGuardedPublishRequest, requestHash string, expectedHead workspaceHeadState, tree workspaceblob.Tree, refs map[string]workspaceblob.ObjectRef, commitErr error) (workspaceVersionReceipt, error) {
	var receipt workspaceVersionReceipt
	var found bool
	readErr := r.store.withReadSnapshot(context.WithoutCancel(ctx), nil, func(ctx context.Context, reads readModel) error {
		var err error
		receipt, found, err = reads.workspacePublication(ctx, request, requestHash, expectedHead.ObjectFormat)
		if err != nil || !found {
			return err
		}
		return checkWorkspacePublicationReferences(ctx, reads, receipt, r.binding, refs)
	})
	if readErr == nil && found {
		if receipt.ParentVersionID == expectedHead.VersionID && receipt.Tree == tree {
			return receipt, nil
		}
		readErr = protocolError(contract.ErrorConflict, "Workspace publication receipt does not match the attempted version")
	}
	if errorCode(readErr) == contract.ErrorIdempotencyConflict {
		return workspaceVersionReceipt{}, readErr
	}
	return workspaceVersionReceipt{}, &Error{
		Code:    contract.ErrorUnavailable,
		Message: "Workspace version publication outcome is unknown; retry with the same publication key and original request",
		Cause:   errors.Join(commitErr, readErr),
		Details: map[string]any{"reason": "workspace_publish_outcome_unknown"},
	}
}
