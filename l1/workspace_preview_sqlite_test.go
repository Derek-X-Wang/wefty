//go:build sqlite_integration

package l1

import (
	"database/sql"
	"path/filepath"
	"testing"

	"github.com/Derek-X-Wang/wefty/fabric"
)

func TestWorkspacePreviewFixtureReleaseAfterAuthorityChange(t *testing.T) {
	selection, reader, base := workspacePreviewFixture()
	ctx := t.Context()
	db, err := sql.Open("sqlite", filepath.Join(t.TempDir(), "preview.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	writer, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()
	var mode string
	if err := writer.QueryRowContext(ctx, `PRAGMA journal_mode = WAL`).Scan(&mode); err != nil || mode != "wal" {
		t.Fatalf("fixture journal mode = %q, err = %v", mode, err)
	}
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := writer.ExecContext(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec(`CREATE TABLE preview_authority (workspace TEXT, version TEXT, reader TEXT, revision INTEGER, read_now INTEGER)`)
	exec(`INSERT INTO preview_authority VALUES (?, ?, ?, 1, 1)`, selection.workspaceID, selection.versionID, reader.UserID)

	// Keep the reader's snapshot on a different checked-out connection.
	readConn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer readConn.Close()
	snapshot, err := readConn.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer snapshot.Rollback()

	const query = `SELECT revision, read_now FROM preview_authority WHERE workspace = ? AND version = ? AND reader = ?`
	prepare := func(tx *sql.Tx) (*workspacePreviewSummary, int) {
		var revision int
		authority := func(selected workspacePreviewSelection, person fabric.Identity) workspacePreviewAuthority {
			facts := base
			if err := tx.QueryRowContext(ctx, query, selected.workspaceID, selected.versionID, person.UserID).Scan(&revision, &facts.readNow); err != nil {
				t.Fatal(err)
			}
			return facts
		}
		coverage := func(selected workspacePreviewSelection) *workspacePreviewSummary {
			return &workspacePreviewSummary{selection: selected, coverageComplete: true}
		}
		summary := openWorkspacePreview(true, selection, reader, authority, coverage)
		return summary, revision
	}
	want := workspacePreviewSummary{selection: selection, coverageComplete: true}
	prepared, revision := prepare(snapshot)
	if prepared == nil || *prepared != want || revision != 1 {
		t.Fatalf("private preview = %+v, revision = %d", prepared, revision)
	}

	// Two committed fixture changes occur while the private summary and its
	// read snapshot are still held. No goroutine or timing assumption is needed.
	exec(`UPDATE preview_authority SET revision = 2, read_now = 0`)
	exec(`UPDATE preview_authority SET revision = 3, read_now = 1`)
	if stale, oldRevision := prepare(snapshot); stale == nil || *stale != want || oldRevision != revision {
		t.Fatalf("stale snapshot preview = %+v, revision = %d", stale, oldRevision)
	}
	if err := snapshot.Rollback(); err != nil {
		t.Fatal(err)
	}

	// Fixture-only release check, serialized with writers. This illustrates
	// the evidence needed at release; the preview function has no such gate.
	release := func(summary *workspacePreviewSummary, observedRevision int) *workspacePreviewSummary {
		exec(`BEGIN IMMEDIATE`)
		defer exec(`ROLLBACK`)
		var currentRevision int
		var readNow bool
		if err := writer.QueryRowContext(ctx, query, selection.workspaceID, selection.versionID, reader.UserID).Scan(&currentRevision, &readNow); err != nil {
			t.Fatal(err)
		}
		if !readNow || currentRevision != observedRevision {
			return nil
		}
		return summary
	}
	if got := release(prepared, revision); got != nil {
		t.Fatalf("changed authority released old preview %+v", got)
	}

	freshSnapshot, err := readConn.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer freshSnapshot.Rollback()
	fresh, freshRevision := prepare(freshSnapshot)
	if fresh == nil || *fresh != want || freshRevision != 3 {
		t.Fatalf("fresh preview = %+v, revision = %d", fresh, freshRevision)
	}
	if err := freshSnapshot.Rollback(); err != nil {
		t.Fatal(err)
	}
	if got := release(fresh, freshRevision); got == nil || *got != want {
		t.Fatalf("fresh release = %+v, want %+v", got, want)
	}
}
