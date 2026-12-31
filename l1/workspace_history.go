package l1

import (
	"context"
	"time"

	"github.com/Derek-X-Wang/wefty/contract"
)

// This file is an internal, unregistered lookup of a Workspace's recorded
// versions. Nothing in production calls it: there is no route, command, flag
// or background work, and OpenStore does not install workspaceSchema.
//
// A lifecycle guard proves participation, not permission to read. The internal
// preview decision covers one exact version, so it cannot authorize a listing
// either. A product caller first needs a current check that its reader may list
// this Workspace.

const workspaceHistoryLimit = 20

// workspaceHistoryEntry names one version for display. It grants nothing: a
// caller must select a version ID explicitly and pass that version's own checks.
type workspaceHistoryEntry struct {
	VersionID string
	CreatedAt time.Time
}

// workspaceHistory holds the newest entries by recorded creation time. More
// reports that older versions were left out. The first entry is not a head
// lookup, because the recorded time follows L1's clock.
type workspaceHistory struct {
	Entries []workspaceHistoryEntry
	More    bool
}

// listGuardedHistory lists at most limit versions of exactly workspaceID under
// an active lifecycle guard. It reads metadata only and opens no object.
func (r *workspaceRoot) listGuardedHistory(ctx context.Context, guard *workspaceLifecycleGuard, workspaceID string, limit int) (workspaceHistory, error) {
	if r == nil || r.store == nil || r.dir == nil || r.binding == "" {
		return workspaceHistory{}, protocolError(contract.ErrorConflict, "Workspace root is not open")
	}
	if limit < 1 || limit > workspaceHistoryLimit {
		return workspaceHistory{}, protocolError(contract.ErrorInvalidRequest, "Workspace history limit must be between 1 and %d", workspaceHistoryLimit)
	}
	use, err := guard.beginUse(r, workspaceID, false, true)
	if err != nil {
		return workspaceHistory{}, err
	}
	defer func() {
		_ = use.release()
	}()

	var history workspaceHistory
	if err := r.store.withReadSnapshot(ctx, nil, func(ctx context.Context, reads readModel) error {
		binding, _, err := reads.workspaceRootBinding(ctx)
		if err != nil {
			return err
		}
		if binding != r.binding {
			return protocolError(contract.ErrorConflict, "Workspace root binding does not match database")
		}
		history, err = reads.workspaceHistory(ctx, workspaceID, limit)
		return err
	}); err != nil {
		return workspaceHistory{}, snapshotReadError(err, "read Workspace history")
	}
	// A published Workspace always has a version. A directory without one is an
	// unpublished remnant, not an empty history.
	if len(history.Entries) == 0 {
		return workspaceHistory{}, protocolError(contract.ErrorNotFound, "Workspace was not found")
	}
	return history, nil
}

// workspaceHistory reads one row past limit to report More. The version ID
// breaks ties between equal creation times. The primary key scopes the scan to
// one Workspace, but the sort still visits all of that Workspace's versions.
func (r *databaseReads) workspaceHistory(ctx context.Context, workspaceID string, limit int) (workspaceHistory, error) {
	rows, err := r.q.QueryContext(ctx, `SELECT version_id, created_ns
		FROM workspace_versions
		WHERE workspace_id=?
		ORDER BY created_ns DESC, version_id DESC LIMIT ?`, workspaceID, limit+1)
	if err != nil {
		return workspaceHistory{}, internalError(err, "list Workspace versions")
	}
	defer rows.Close()
	var history workspaceHistory
	for rows.Next() {
		var entry workspaceHistoryEntry
		var createdNS int64
		if err := rows.Scan(&entry.VersionID, &createdNS); err != nil {
			return workspaceHistory{}, internalError(err, "scan Workspace version")
		}
		entry.CreatedAt = time.Unix(0, createdNS).UTC()
		history.Entries = append(history.Entries, entry)
	}
	if err := rows.Err(); err != nil {
		return workspaceHistory{}, internalError(err, "list Workspace versions")
	}
	if len(history.Entries) > limit {
		history.Entries = history.Entries[:limit]
		history.More = true
	}
	return history, nil
}
