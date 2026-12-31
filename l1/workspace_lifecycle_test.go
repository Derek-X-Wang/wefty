package l1

import (
	"bufio"
	"bytes"
	"context"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Derek-X-Wang/wefty/contract"
	"github.com/Derek-X-Wang/wefty/fabric"
	"github.com/Derek-X-Wang/wefty/l1/internal/workspaceblob"
)

const workspaceGuardHandshakePrefix = "WEFTY_WS_GUARD_STATE:"

type workspaceGuardChild struct {
	cmd    *exec.Cmd
	stdin  io.WriteCloser
	stderr *bytes.Buffer
	waited bool
}

func startWorkspaceGuardChild(t *testing.T, dbPath, rootPath, workspaceID, mode string) (*workspaceGuardChild, string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	t.Cleanup(cancel)
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestWorkspaceLifecycleGuardCrossProcessSharingAndExclusion$", "-test.count=1")
	cmd.Env = append(os.Environ(),
		"WEFTY_TEST_WS_GUARD_CHILD_MODE="+mode,
		"WEFTY_TEST_WS_GUARD_DB="+dbPath,
		"WEFTY_TEST_WS_GUARD_ROOT="+rootPath,
		"WEFTY_TEST_WS_GUARD_ID="+workspaceID,
	)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	child := &workspaceGuardChild{cmd: cmd, stdin: stdin, stderr: &stderr}
	t.Cleanup(func() {
		if !child.waited {
			_ = child.stdin.Close()
			if child.cmd.Process != nil {
				_ = child.cmd.Process.Kill()
			}
			_ = child.cmd.Wait()
		}
	})
	scanner := bufio.NewScanner(stdout)
	var seen []string
	for scanner.Scan() {
		line := scanner.Text()
		seen = append(seen, line)
		if state, ok := strings.CutPrefix(line, workspaceGuardHandshakePrefix); ok {
			return child, state
		}
	}
	_ = stdin.Close()
	waitErr := cmd.Wait()
	child.waited = true
	t.Fatalf("child mode=%s ended before handshake: scan=%v wait=%v stdout=%q stderr=%q",
		mode, scanner.Err(), waitErr, strings.Join(seen, "\n"), stderr.String())
	return nil, ""
}

func (c *workspaceGuardChild) stopAndWait(t *testing.T) {
	t.Helper()
	if c.waited {
		return
	}
	if err := c.stdin.Close(); err != nil {
		t.Fatalf("close child stdin: %v", err)
	}
	err := c.cmd.Wait()
	c.waited = true
	if err != nil {
		t.Fatalf("child exit failed: %v stderr=%q", err, c.stderr.String())
	}
}

func workspacePublishLimits() workspaceblob.ConfirmationLimits {
	return workspaceblob.ConfirmationLimits{
		Depth:       4,
		Objects:     16,
		Entries:     16,
		RawBytes:    1 << 20,
		StoredBytes: 2 << 20,
	}
}

func writeUnknownWorkspaceRemnant(t *testing.T, rootPath, workspaceID, name, content string) (string, os.FileInfo) {
	t.Helper()
	path := filepath.Join(rootPath, "workspaces", workspaceID, name)
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	info, err := os.Lstat(path)
	if err != nil {
		t.Fatal(err)
	}
	return path, info
}

func assertUnknownRemnantIntact(t *testing.T, path string, before os.FileInfo, wantContent string) {
	t.Helper()
	after, err := os.Lstat(path)
	if err != nil {
		t.Fatalf("unknown remnant %q disappeared or errored: %v", path, err)
	}
	if !os.SameFile(before, after) || after.Mode() != before.Mode() {
		t.Fatalf("unknown remnant %q identity/mode changed", path)
	}
	data, err := os.ReadFile(path)
	if err != nil || string(data) != wantContent {
		t.Fatalf("unknown remnant %q content = %q, %v; want %q", path, string(data), err, wantContent)
	}
}

func assertWorkspaceErrorReason(t *testing.T, err error, wantCode contract.ErrorCode, wantReason string) {
	t.Helper()
	if errorCode(err) != wantCode {
		t.Fatalf("error = %v (code %q); want code %q", err, errorCode(err), wantCode)
	}
	if wantReason == "" {
		return
	}
	var typed *Error
	if !errors.As(err, &typed) || typed.Details["reason"] != wantReason {
		t.Fatalf("error = %v (details %+v); want reason %q", err, typed, wantReason)
	}
}

func TestOpenExistingWorkspaceRootGuardedExactVersionRead(t *testing.T) {
	f := newWorkspaceFixture(t)
	req := workspaceRequest()
	created, _, err := f.root.createEmpty(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	seedGuard, err := f.root.acquireWorkspaceLifecycleGuard(created.WorkspaceID, workspaceLockShared)
	if err != nil {
		t.Fatal(err)
	}
	defer seedGuard.Close()
	const payload = "selected synthetic version"
	seed := workspaceGuardedPublishRequest{
		WorkspaceID:          created.WorkspaceID,
		Owner:                req.Owner,
		Writer:               req.Owner,
		ExpectedHeadRevision: 1,
		Files:                []workspaceStagedFile{{Name: "selected.txt", Mode: workspaceblob.File, Body: []byte(payload)}},
		Limits:               workspacePublishLimits(),
	}
	selected, err := f.root.publishGuardedVersion(t.Context(), seedGuard, seed)
	if err != nil {
		t.Fatal(err)
	}
	seed.ExpectedHeadRevision = selected.HeadRevision
	seed.Files = []workspaceStagedFile{{Name: "newer.txt", Mode: workspaceblob.File, Body: []byte("newer synthetic head")}}
	newer, err := f.root.publishGuardedVersion(t.Context(), seedGuard, seed)
	if err != nil {
		t.Fatal(err)
	}
	if err := seedGuard.Close(); err != nil {
		t.Fatal(err)
	}

	root, err := f.store.openExistingWorkspaceRoot(t.Context(), f.path)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	guard, err := root.acquireWorkspaceLifecycleGuard(selected.WorkspaceID, workspaceLockShared)
	if err != nil {
		t.Fatal(err)
	}
	defer guard.Close()
	use, err := guard.beginUse(root, selected.WorkspaceID, false, true)
	if err != nil {
		t.Fatal(err)
	}
	defer use.release()

	var version workspaceVersionRecord
	if err := root.store.withReadSnapshot(t.Context(), nil, func(ctx context.Context, reads readModel) error {
		binding, _, err := reads.workspaceRootBinding(ctx)
		if err != nil {
			return err
		}
		if binding != root.binding {
			return fmt.Errorf("binding changed during read")
		}
		head, found, err := reads.workspaceHeadState(ctx, selected.WorkspaceID)
		if err != nil || !found || head.VersionID != newer.VersionID || head.Tree != newer.Tree {
			return fmt.Errorf("newer head = %+v, found=%t, err=%v", head, found, err)
		}
		version, found, err = reads.workspaceVersionRecord(ctx, selected.WorkspaceID, selected.VersionID)
		if err != nil || !found {
			return fmt.Errorf("selected version found=%t, err=%v", found, err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if version.WorkspaceID != selected.WorkspaceID || version.VersionID != selected.VersionID || version.Tree != selected.Tree {
		t.Fatalf("selected version = %+v; want %+v", version, selected)
	}
	reader, err := use.openBlobStore(selected.ObjectFormat)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	entries, err := reader.GetTree(version.Tree)
	blob := hashWorkspaceBlob(selected.ObjectFormat, []byte(payload))
	if err != nil || len(entries) != 1 || entries[0] != (workspaceblob.TreeEntry{Name: "selected.txt", Mode: workspaceblob.File, OID: blob.OID}) {
		t.Fatalf("selected root tree = %v, %v", entries, err)
	}

	exclusiveRan := false
	probe := func(*workspaceLifecycleGuard) error {
		exclusiveRan = true
		return nil
	}
	err = f.root.withExclusiveWorkspaceGuard(selected.WorkspaceID, probe)
	assertWorkspaceErrorReason(t, err, contract.ErrorUnavailable, "workspace_lifecycle_lock_busy")
	if exclusiveRan {
		t.Fatal("exclusive probe ran during guarded read")
	}
	var body bytes.Buffer
	if err := reader.Get(blob, &body); err != nil || body.String() != payload {
		t.Fatalf("selected blob = %q, %v", body.String(), err)
	}
	if err := reader.Close(); err != nil {
		t.Fatal(err)
	}
	if err := guard.Close(); err != nil {
		t.Fatal(err)
	}
	if err := use.release(); err != nil {
		t.Fatal(err)
	}
	// The verified bytes are still only an in-memory result. The cooperating
	// exclusive probe can proceed before any fake delivery of that result.
	if err := f.root.withExclusiveWorkspaceGuard(selected.WorkspaceID, probe); err != nil || !exclusiveRan {
		t.Fatalf("exclusive probe after read = %v, ran=%t", err, exclusiveRan)
	}
	assertWorkspaceBinding(t, f.store, f.root.binding)
}

// TestWorkspaceLifecycleGuardCrossProcessSharingAndExclusion proves that
// genuinely separate owned processes share LOCK_SH, contend with LOCK_EX on the
// same Workspace directory identity, leave cleanup untouched when exclusive
// acquisition fails, and release the lock cleanly when an owned child exits.
func TestWorkspaceLifecycleGuardCrossProcessSharingAndExclusion(t *testing.T) {
	if childMode := os.Getenv("WEFTY_TEST_WS_GUARD_CHILD_MODE"); childMode != "" {
		dbPath := os.Getenv("WEFTY_TEST_WS_GUARD_DB")
		rootPath := os.Getenv("WEFTY_TEST_WS_GUARD_ROOT")
		wsID := os.Getenv("WEFTY_TEST_WS_GUARD_ID")
		store, err := openTestStore(t, dbPath, StoreOptions{})
		if err != nil {
			t.Fatalf("child openTestStore: %v", err)
		}
		defer store.Close()
		root, err := store.openWorkspaceRoot(t.Context(), rootPath)
		if err != nil {
			t.Fatalf("child openWorkspaceRoot: %v", err)
		}
		defer root.Close()

		lockMode := workspaceLockShared
		if childMode == "exclusive" || childMode == "try_exclusive" {
			lockMode = workspaceLockExclusive
		}
		guard, err := root.acquireWorkspaceLifecycleGuard(wsID, lockMode)
		if err != nil {
			if errorCode(err) == contract.ErrorUnavailable {
				fmt.Fprintln(os.Stdout, workspaceGuardHandshakePrefix+"busy")
				return
			}
			t.Fatalf("child acquire (%s): %v", childMode, err)
		}
		if childMode == "try_shared" || childMode == "try_exclusive" {
			fmt.Fprintln(os.Stdout, workspaceGuardHandshakePrefix+"acquired")
			if err := guard.Close(); err != nil {
				t.Fatalf("child close probe guard: %v", err)
			}
			return
		}
		fmt.Fprintln(os.Stdout, workspaceGuardHandshakePrefix+"acquired")
		_, _ = io.Copy(io.Discard, os.Stdin)
		if childMode == "shared_exit_abrupt" {
			// Exit directly without defers or explicit unlock so the OS kernel
			// releases the held directory flock on process termination.
			os.Exit(0)
		}
		if err := guard.Close(); err != nil {
			t.Fatalf("child close held guard: %v", err)
		}
		return
	}

	f := newWorkspaceFixture(t)
	reqA := workspaceRequest()
	reqA.IdempotencyKey = "ws-a"
	wsA, _, err := f.root.createEmpty(t.Context(), reqA)
	if err != nil {
		t.Fatal(err)
	}
	reqB := workspaceRequest()
	reqB.IdempotencyKey = "ws-b"
	reqB.Name = "other"
	wsB, _, err := f.root.createEmpty(t.Context(), reqB)
	if err != nil {
		t.Fatal(err)
	}

	remnantPath, remnantInfo := writeUnknownWorkspaceRemnant(t, f.path, wsA.WorkspaceID, ".tmp-unknown-remnant", "keep-me")
	// Stage one confirmed object in wsA so we prove failed exclusive cleanup
	// leaves real Workspace objects completely intact.
	seedGuard, err := f.root.acquireWorkspaceLifecycleGuard(wsA.WorkspaceID, workspaceLockShared)
	if err != nil {
		t.Fatal(err)
	}
	seedReceipt, err := f.root.publishGuardedVersion(t.Context(), seedGuard, workspaceGuardedPublishRequest{
		WorkspaceID:          wsA.WorkspaceID,
		Owner:                reqA.Owner,
		Writer:               reqA.Owner,
		ExpectedHeadRevision: 1,
		Files:                []workspaceStagedFile{{Name: "hello.txt", Mode: workspaceblob.File, Body: []byte("hello world")}},
		Limits:               workspacePublishLimits(),
	})
	if err != nil {
		_ = seedGuard.Close()
		t.Fatalf("seed publish: %v", err)
	}
	if err := seedGuard.Close(); err != nil {
		t.Fatal(err)
	}

	// Two separate owned child processes share LOCK_SH on wsA simultaneously.
	child1, state1 := startWorkspaceGuardChild(t, f.database, f.path, wsA.WorkspaceID, "shared")
	if state1 != "acquired" {
		t.Fatalf("child1 shared state = %q, want acquired", state1)
	}
	child2, state2 := startWorkspaceGuardChild(t, f.database, f.path, wsA.WorkspaceID, "shared")
	if state2 != "acquired" {
		t.Fatalf("child2 shared state = %q, want acquired", state2)
	}

	// Exclusive acquisition contends across processes and never invokes cleanup.
	probeEx, probeExState := startWorkspaceGuardChild(t, f.database, f.path, wsA.WorkspaceID, "try_exclusive")
	probeEx.stopAndWait(t)
	if probeExState != "busy" {
		t.Fatalf("child try_exclusive while shared held = %q, want busy", probeExState)
	}
	cleanupRan := false
	err = f.root.withExclusiveWorkspaceGuard(wsA.WorkspaceID, func(*workspaceLifecycleGuard) error {
		cleanupRan = true
		return nil
	})
	assertWorkspaceErrorReason(t, err, contract.ErrorUnavailable, "workspace_lifecycle_lock_busy")
	if cleanupRan {
		t.Fatal("exclusive cleanup callback ran despite failed exclusive acquisition")
	}

	// A different Workspace identity in the same root can still acquire LOCK_EX.
	otherRan := false
	if err := f.root.withExclusiveWorkspaceGuard(wsB.WorkspaceID, func(g *workspaceLifecycleGuard) error {
		otherRan = true
		return g.verifyHeld(f.root, wsB.WorkspaceID, true)
	}); err != nil || !otherRan {
		t.Fatalf("unrelated Workspace exclusive acquisition = %v, ran=%t", err, otherRan)
	}

	// Releasing only child1 still leaves child2 blocking exclusive access.
	child1.stopAndWait(t)
	if err := f.root.withExclusiveWorkspaceGuard(wsA.WorkspaceID, func(*workspaceLifecycleGuard) error {
		cleanupRan = true
		return nil
	}); errorCode(err) != contract.ErrorUnavailable {
		t.Fatalf("exclusive while second shared child alive = %v, want unavailable", err)
	}
	if cleanupRan {
		t.Fatal("exclusive cleanup ran while second shared child held guard")
	}

	// Once child2 exits, exclusive acquisition succeeds and excludes new children.
	child2.stopAndWait(t)
	exGuard, err := f.root.acquireWorkspaceLifecycleGuard(wsA.WorkspaceID, workspaceLockExclusive)
	if err != nil {
		t.Fatalf("exclusive after shared children exited: %v", err)
	}
	probeSh, probeShState := startWorkspaceGuardChild(t, f.database, f.path, wsA.WorkspaceID, "try_shared")
	probeSh.stopAndWait(t)
	if probeShState != "busy" {
		_ = exGuard.Close()
		t.Fatalf("child try_shared while exclusive held = %q, want busy", probeShState)
	}
	probeEx2, probeEx2State := startWorkspaceGuardChild(t, f.database, f.path, wsA.WorkspaceID, "try_exclusive")
	probeEx2.stopAndWait(t)
	if probeEx2State != "busy" {
		_ = exGuard.Close()
		t.Fatalf("child try_exclusive while exclusive held = %q, want busy", probeEx2State)
	}
	if err := exGuard.Close(); err != nil {
		t.Fatal(err)
	}

	// An owned child that exits abruptly without explicit unlock releases its lock.
	abruptChild, abruptState := startWorkspaceGuardChild(t, f.database, f.path, wsA.WorkspaceID, "shared_exit_abrupt")
	if abruptState != "acquired" {
		t.Fatalf("abrupt child shared state = %q, want acquired", abruptState)
	}
	if err := f.root.withExclusiveWorkspaceGuard(wsA.WorkspaceID, func(*workspaceLifecycleGuard) error {
		cleanupRan = true
		return nil
	}); errorCode(err) != contract.ErrorUnavailable {
		t.Fatalf("exclusive while abrupt child alive = %v, want unavailable", err)
	}
	abruptChild.stopAndWait(t)
	exclusiveAfterExit := false
	if err := f.root.withExclusiveWorkspaceGuard(wsA.WorkspaceID, func(*workspaceLifecycleGuard) error {
		exclusiveAfterExit = true
		return nil
	}); err != nil || !exclusiveAfterExit {
		t.Fatalf("exclusive after abrupt child exit = %v, ran=%t", err, exclusiveAfterExit)
	}

	// Verify both the published tree object and unknown remnant remained intact.
	assertUnknownRemnantIntact(t, remnantPath, remnantInfo, "keep-me")
	reader, err := workspaceblob.Open(f.path, wsA.WorkspaceID, workspaceblob.SHA256)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	entries, err := reader.GetTree(seedReceipt.Tree)
	if err != nil || len(entries) != 1 || entries[0].Name != "hello.txt" {
		t.Fatalf("seed tree after failed exclusive attempts = %v, %v", entries, err)
	}
}

// TestWorkspaceGuardedPublishAllowsCompetingWriterDuringStagedCopy proves that
// SQLite's write lock is not held during staged copy: a separate writable
// connection commits unrelated metadata while staging is paused mid-copy, and
// the Workspace lifecycle guard still excludes exclusive acquisition.
func TestWorkspaceGuardedPublishAllowsCompetingWriterDuringStagedCopy(t *testing.T) {
	f := newWorkspaceFixture(t)
	created, _, err := f.root.createEmpty(t.Context(), workspaceRequest())
	if err != nil {
		t.Fatal(err)
	}
	competingStore, err := openTestStore(t, f.database, StoreOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer competingStore.Close()
	competingRoot, err := competingStore.openWorkspaceRoot(t.Context(), f.path)
	if err != nil {
		t.Fatal(err)
	}
	defer competingRoot.Close()

	enteredStaging := make(chan struct{})
	releaseStaging := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseStaging) }) }
	f.store.reconfigurationHook = func(point string) error {
		if point == "workspace_publish_staging" {
			close(enteredStaging)
			<-releaseStaging
		}
		return nil
	}

	guard, err := f.root.acquireWorkspaceLifecycleGuard(created.WorkspaceID, workspaceLockShared)
	if err != nil {
		t.Fatal(err)
	}
	defer guard.Close()

	type publishOutcome struct {
		receipt workspaceVersionReceipt
		err     error
	}
	done := make(chan publishOutcome, 1)
	go func() {
		receipt, err := f.root.publishGuardedVersion(t.Context(), guard, workspaceGuardedPublishRequest{
			WorkspaceID:          created.WorkspaceID,
			Owner:                created.Owner,
			Writer:               created.Owner,
			ExpectedHeadRevision: 1,
			Files:                []workspaceStagedFile{{Name: "notes.txt", Mode: workspaceblob.File, Body: []byte("staged while db is writable")}},
			Limits:               workspacePublishLimits(),
		})
		done <- publishOutcome{receipt: receipt, err: err}
	}()
	waited := false
	defer func() {
		release()
		if !waited {
			<-done
		}
	}()

	select {
	case <-enteredStaging:
	case outcome := <-done:
		waited = true
		t.Fatalf("publish ended before staging checkpoint: receipt=%+v err=%v", outcome.receipt, outcome.err)
	}

	// Competing writable connection makes progress while staged copy is paused.
	otherReq := workspaceRequest()
	otherReq.IdempotencyKey = "competing-during-staging"
	otherReq.Name = "competing"
	otherWS, replayed, err := competingRoot.createEmpty(t.Context(), otherReq)
	if err != nil || replayed || otherWS.WorkspaceID == "" {
		t.Fatalf("competing writer blocked during staged copy: %+v, %t, %v", otherWS, replayed, err)
	}
	if _, _, err := competingStore.CreateJob(t.Context(), validJobSpec("competing-job-during-staging", nil)); err != nil {
		t.Fatalf("competing job write blocked during staged copy: %v", err)
	}

	// Meanwhile, exclusive acquisition on the actively staging Workspace fails closed.
	exclusiveRan := false
	err = competingRoot.withExclusiveWorkspaceGuard(created.WorkspaceID, func(*workspaceLifecycleGuard) error {
		exclusiveRan = true
		return nil
	})
	assertWorkspaceErrorReason(t, err, contract.ErrorUnavailable, "workspace_lifecycle_lock_busy")
	if exclusiveRan {
		t.Fatal("exclusive cleanup ran during active staged copy")
	}

	release()
	outcome := <-done
	waited = true
	if outcome.err != nil {
		t.Fatalf("guarded publish failed: %v", outcome.err)
	}
	if outcome.receipt.HeadRevision != 2 || outcome.receipt.ParentVersionID != created.VersionID || outcome.receipt.SettledReadback {
		t.Fatalf("unexpected publish receipt: %+v", outcome.receipt)
	}

	// Verify published tree is readable and verified.
	reader, err := workspaceblob.Open(f.path, created.WorkspaceID, workspaceblob.SHA256)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	entries, err := reader.GetTree(outcome.receipt.Tree)
	if err != nil || len(entries) != 1 || entries[0].Name != "notes.txt" {
		t.Fatalf("published tree = %v, %v", entries, err)
	}
	var body bytes.Buffer
	blob := hashWorkspaceBlob(workspaceblob.SHA256, []byte("staged while db is writable"))
	if err := reader.Get(blob, &body); err != nil || body.String() != "staged while db is writable" {
		t.Fatalf("published blob = %q, %v", body.String(), err)
	}
}

func TestWorkspaceGuardedPublishObjectLimitRejectsBeforeWriting(t *testing.T) {
	f := newWorkspaceFixture(t)
	created, _, err := f.root.createEmpty(t.Context(), workspaceRequest())
	if err != nil {
		t.Fatal(err)
	}
	guard, err := f.root.acquireWorkspaceLifecycleGuard(created.WorkspaceID, workspaceLockShared)
	if err != nil {
		t.Fatal(err)
	}
	defer guard.Close()

	objects, err := os.OpenRoot(filepath.Join(f.path, "workspaces", created.WorkspaceID, "objects"))
	if err != nil {
		t.Fatal(err)
	}
	defer objects.Close()
	inventory := func() map[string][]byte {
		t.Helper()
		files := make(map[string][]byte)
		if err := fs.WalkDir(objects.FS(), ".", func(name string, entry fs.DirEntry, err error) error {
			if err != nil || entry.IsDir() {
				return err
			}
			if !entry.Type().IsRegular() || len(name) != 65 || name[2] != '/' {
				return fmt.Errorf("unexpected loose object entry %q", name)
			}
			oid := name[:2] + name[3:]
			if _, err := hex.DecodeString(oid); err != nil {
				return err
			}
			body, err := objects.ReadFile(name)
			if err != nil {
				return err
			}
			files[oid] = body
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		return files
	}
	before := inventory()
	if len(before) != 1 || before[created.Tree.OID] == nil {
		t.Fatalf("initial empty Workspace object count = %d, want only the committed root", len(before))
	}

	files := []workspaceStagedFile{
		{Name: "a.txt", Mode: workspaceblob.File, Body: []byte("a")},
		{Name: "b.txt", Mode: workspaceblob.File, Body: []byte("b")},
	}
	limits := workspacePublishLimits()
	// Two distinct blob OIDs plus the new root tree need three objects. Shared
	// OIDs would count only once; the two file entries fit the entry limit.
	limits.Objects = 2
	request := workspaceGuardedPublishRequest{
		WorkspaceID:          created.WorkspaceID,
		Owner:                created.Owner,
		Writer:               created.Owner,
		ExpectedHeadRevision: created.HeadRevision,
		Files:                files,
		Limits:               limits,
	}
	invalid := request
	invalid.Limits.Objects = 0
	if receipt, err := f.root.publishGuardedVersion(t.Context(), guard, invalid); errorCode(err) != contract.ErrorInvalidRequest || receipt != (workspaceVersionReceipt{}) {
		t.Fatalf("zero object limit publish = %+v, %v; want invalid request and no receipt", receipt, err)
	}
	receipt, err := f.root.publishGuardedVersion(t.Context(), guard, request)
	if !errors.Is(err, workspaceblob.ErrInvalid) || !strings.Contains(scrubbedCause(err), "confirmation object or raw byte limit exceeded") || receipt != (workspaceVersionReceipt{}) {
		t.Fatalf("over-limit publish = %+v, %s; want confirmation limit refusal and no receipt", receipt, scrubbedCause(err))
	}
	if apiErr := apiErrorFromDecision(err); apiErr.Code != contract.ErrorInternal || apiErr.Message != "internal server error" {
		t.Fatalf("over-limit API error = %+v; want sanitized internal error", apiErr)
	}
	f.check(t, 1, 1)
	var headVersion string
	var headRevision int64
	if err := f.store.db.QueryRowContext(t.Context(), `SELECT version_id, revision FROM workspace_refs WHERE workspace_id=? AND name='head'`, created.WorkspaceID).Scan(&headVersion, &headRevision); err != nil {
		t.Fatal(err)
	}
	if headVersion != created.VersionID || headRevision != created.HeadRevision {
		t.Fatalf("head changed on refusal: (%q, %d)", headVersion, headRevision)
	}

	after := inventory()
	if len(after) != len(before) || !bytes.Equal(after[created.Tree.OID], before[created.Tree.OID]) {
		t.Fatalf("object inventory changed from %d to %d; want no new loose objects and unchanged original root", len(before), len(after))
	}
	t.Logf("object count %d -> %d after refusal; original root unchanged", len(before), len(after))
}

func TestWorkspaceGuardedPublishObjectLimitSharedBoundary(t *testing.T) {
	f := newWorkspaceFixture(t)
	created, _, err := f.root.createEmpty(t.Context(), workspaceRequest())
	if err != nil {
		t.Fatal(err)
	}
	guard, err := f.root.acquireWorkspaceLifecycleGuard(created.WorkspaceID, workspaceLockShared)
	if err != nil {
		t.Fatal(err)
	}
	defer guard.Close()

	body := []byte("a")
	files := []workspaceStagedFile{
		{Name: "a.txt", Mode: workspaceblob.File, Body: body},
		{Name: "b.txt", Mode: workspaceblob.File, Body: body},
		{Name: "c.txt", Mode: workspaceblob.Executable, Body: body},
	}
	limits := workspacePublishLimits()
	limits.Objects = 2 // Three entries share one blob OID, plus the root OID.
	receipt, err := f.root.publishGuardedVersion(t.Context(), guard, workspaceGuardedPublishRequest{
		WorkspaceID:          created.WorkspaceID,
		Owner:                created.Owner,
		Writer:               created.Owner,
		ExpectedHeadRevision: created.HeadRevision,
		Files:                files,
		Limits:               limits,
	})
	if err != nil || receipt.VersionID == "" || receipt.ParentVersionID != created.VersionID || receipt.HeadRevision != created.HeadRevision+1 {
		t.Fatalf("shared-content boundary publish = %+v, %v", receipt, err)
	}
	reader, err := workspaceblob.Open(f.path, created.WorkspaceID, created.ObjectFormat)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	entries, err := reader.GetTree(receipt.Tree)
	if err != nil || len(entries) != len(files) {
		t.Fatalf("published tree = %v, %v", entries, err)
	}
	blob := hashWorkspaceBlob(created.ObjectFormat, body)
	if receipt.Tree.OID == blob.OID {
		t.Fatal("published root shares the blob OID")
	}
	for i, file := range files {
		if entries[i] != (workspaceblob.TreeEntry{Name: file.Name, Mode: file.Mode, OID: blob.OID}) {
			t.Fatalf("published entry %d = %+v", i, entries[i])
		}
	}
	var readback bytes.Buffer
	if err := reader.Get(blob, &readback); err != nil || !bytes.Equal(readback.Bytes(), body) {
		t.Fatalf("shared blob = %q, %v", readback.Bytes(), err)
	}
}

// TestWorkspaceGuardedPublishRejectsCommittedRevocation proves that a
// synthetic revocation committed before the commit-time check yields no
// user-visible metadata, head change, result or success receipt, and leaves
// unknown remnants untouched.
func TestWorkspaceGuardedPublishRejectsCommittedRevocation(t *testing.T) {
	for _, kind := range []string{"attempt_completed", "node_boot_replaced", "head_moved"} {
		t.Run(kind, func(t *testing.T) {
			wall := &fakeClock{now: time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)}
			clock := &seatBootTestClock{fakeClock: wall, boot: "ws-revoke-boot", elapsed: time.Hour}
			dbPath := filepath.Join(t.TempDir(), "l1.sqlite")
			rootPath := filepath.Join(t.TempDir(), "workspace-root")
			opts := StoreOptions{Clock: clock, LeaseDuration: time.Minute, NodeStaleAfter: 12 * time.Hour, NodeDeadAfter: 24 * time.Hour}

			store, err := openTestStore(t, dbPath, opts)
			if err != nil {
				t.Fatal(err)
			}
			defer store.Close()
			if _, err := store.db.ExecContext(t.Context(), workspaceSchema); err != nil {
				t.Fatal(err)
			}
			root, err := store.openWorkspaceRoot(t.Context(), rootPath)
			if err != nil {
				t.Fatal(err)
			}
			defer root.Close()

			competingStore, err := openTestStore(t, dbPath, opts)
			if err != nil {
				t.Fatal(err)
			}
			defer competingStore.Close()
			competingRoot, err := competingStore.openWorkspaceRoot(t.Context(), rootPath)
			if err != nil {
				t.Fatal(err)
			}
			defer competingRoot.Close()

			created, _, err := root.createEmpty(t.Context(), workspaceRequest())
			if err != nil {
				t.Fatal(err)
			}
			remnantPath, remnantInfo := writeUnknownWorkspaceRemnant(t, rootPath, created.WorkspaceID, "unknown-remnant", "do-not-delete")

			node := registerStoreNode(t, store, wall, "ws-revoke-node", "boot-1")
			job, _, err := store.CreateJob(t.Context(), validJobSpec("ws-revoke-"+kind, nil))
			if err != nil {
				t.Fatal(err)
			}
			claim, err := store.ClaimJob(t.Context(), "agent-ws-revoke-node", node.NodeID, node.BootSessionID, contract.JobClassOneShot)
			if err != nil || claim == nil {
				t.Fatalf("claim = %+v, %v", claim, err)
			}
			scope, err := store.ResolveAttemptCredential(t.Context(), claim.AttemptToken, "agent-ws-revoke-node")
			if err != nil {
				t.Fatal(err)
			}

			enteredStaging := make(chan struct{})
			releaseStaging := make(chan struct{})
			var releaseOnce sync.Once
			release := func() { releaseOnce.Do(func() { close(releaseStaging) }) }
			store.reconfigurationHook = func(point string) error {
				if point == "workspace_publish_staging" {
					close(enteredStaging)
					<-releaseStaging
				}
				return nil
			}

			guard, err := root.acquireWorkspaceLifecycleGuard(created.WorkspaceID, workspaceLockShared)
			if err != nil {
				t.Fatal(err)
			}
			defer guard.Close()

			type publishOutcome struct {
				receipt workspaceVersionReceipt
				err     error
			}
			done := make(chan publishOutcome, 1)
			go func() {
				receipt, err := root.publishGuardedVersion(t.Context(), guard, workspaceGuardedPublishRequest{
					WorkspaceID:          created.WorkspaceID,
					Owner:                created.Owner,
					Writer:               created.Owner,
					ExpectedHeadRevision: 1,
					Files:                []workspaceStagedFile{{Name: "revoked.txt", Mode: workspaceblob.File, Body: []byte("must not publish")}},
					AttemptScope:         &scope,
					Limits:               workspacePublishLimits(),
				})
				done <- publishOutcome{receipt: receipt, err: err}
			}()
			waited := false
			defer func() {
				release()
				if !waited {
					<-done
				}
			}()

			select {
			case <-enteredStaging:
			case outcome := <-done:
				waited = true
				t.Fatalf("publish ended before staging checkpoint: receipt=%+v err=%v", outcome.receipt, outcome.err)
			}

			// Commit the synthetic revocation on a competing writable connection
			// after preflight passed and before the publish check runs.
			wantCode := contract.ErrorUnauthorized
			wantVersions := 1
			wantHeadVersion := created.VersionID
			wantHeadRev := int64(1)
			switch kind {
			case "attempt_completed":
				exitCode := 0
				if _, err := competingStore.CompleteAttempt(t.Context(), "agent-ws-revoke-node", job.JobID, claim.Lease.AttemptID, CompletionRequest{
					FencingToken:   claim.Lease.FencingToken,
					IdempotencyKey: "revoke-attempt",
					Result:         ProcessResult{ExitCode: &exitCode},
				}); err != nil {
					t.Fatal(err)
				}
			case "node_boot_replaced":
				if _, err := competingStore.RegisterNode(t.Context(), fabric.Identity{NodeID: "agent-ws-revoke-node"}, contract.NodeRegistration{
					NodeID: node.NodeID, BootSessionID: "boot-2", RootInstanceID: "root-ws-revoke-node",
					OS: "linux", Architecture: "arm64", AgentVersion: "test",
					Capabilities: map[string]bool{"kind:process": true}, CapabilityRevision: 2, CapabilityObservedAt: wall.Now(), MissingCapabilities: []string{},
				}, DefaultNodePolicy("service"), true); err != nil {
					t.Fatal(err)
				}
			case "head_moved":
				wantCode = contract.ErrorConflict
				competingGuard, err := competingRoot.acquireWorkspaceLifecycleGuard(created.WorkspaceID, workspaceLockShared)
				if err != nil {
					t.Fatal(err)
				}
				winner, err := competingRoot.publishGuardedVersion(t.Context(), competingGuard, workspaceGuardedPublishRequest{
					WorkspaceID:          created.WorkspaceID,
					Owner:                created.Owner,
					Writer:               created.Owner,
					ExpectedHeadRevision: 1,
					Files:                []workspaceStagedFile{{Name: "winner.txt", Mode: workspaceblob.File, Body: []byte("winner")}},
					Limits:               workspacePublishLimits(),
				})
				_ = competingGuard.Close()
				if err != nil {
					t.Fatal(err)
				}
				wantVersions = 2
				wantHeadVersion = winner.VersionID
				wantHeadRev = 2
			}

			release()
			outcome := <-done
			waited = true
			if errorCode(outcome.err) != wantCode {
				t.Fatalf("publish after %s = %v (code %q); want %q", kind, outcome.err, errorCode(outcome.err), wantCode)
			}
			if outcome.receipt != (workspaceVersionReceipt{}) {
				t.Fatalf("revoked publish returned non-zero result/receipt: %+v", outcome.receipt)
			}

			// Verify no user-visible metadata, head change or extra receipt.
			var versionCount, receiptCount int
			if err := store.db.QueryRowContext(t.Context(), `SELECT COUNT(*) FROM workspace_versions WHERE workspace_id=?`, created.WorkspaceID).Scan(&versionCount); err != nil {
				t.Fatal(err)
			}
			if versionCount != wantVersions {
				t.Fatalf("workspace_versions count = %d, want %d", versionCount, wantVersions)
			}
			if err := store.db.QueryRowContext(t.Context(), `SELECT COUNT(*) FROM workspace_create_receipts`).Scan(&receiptCount); err != nil {
				t.Fatal(err)
			}
			if receiptCount != 1 {
				t.Fatalf("workspace_create_receipts count = %d, want 1", receiptCount)
			}
			var headVersion string
			var headRevision int64
			if err := store.db.QueryRowContext(t.Context(), `SELECT version_id, revision FROM workspace_refs WHERE workspace_id=? AND name='head'`, created.WorkspaceID).Scan(&headVersion, &headRevision); err != nil {
				t.Fatal(err)
			}
			if headVersion != wantHeadVersion || headRevision != wantHeadRev {
				t.Fatalf("head = (%q, rev %d); want (%q, rev %d)", headVersion, headRevision, wantHeadVersion, wantHeadRev)
			}
			assertUnknownRemnantIntact(t, remnantPath, remnantInfo, "do-not-delete")
		})
	}
}

// TestWorkspaceGuardedPublishDistinguishesLostReplyFromPreCommitFailure proves
// that pre-commit failures, canceled pre-commit writes, committed-but-lost-reply
// writes, and unreadable post-commit outcomes remain distinct and honest.
func TestWorkspaceGuardedPublishDistinguishesLostReplyFromPreCommitFailure(t *testing.T) {
	t.Run("pre_commit_failure", func(t *testing.T) {
		f := newWorkspaceFixture(t)
		created, _, err := f.root.createEmpty(t.Context(), workspaceRequest())
		if err != nil {
			t.Fatal(err)
		}
		remnantPath, remnantInfo := writeUnknownWorkspaceRemnant(t, f.path, created.WorkspaceID, "unknown-precommit", "keep")
		injected := errors.New("injected pre-commit refusal")
		f.store.reconfigurationHook = func(point string) error {
			if point == "workspace_publish_recorded" {
				return injected
			}
			return nil
		}
		guard, err := f.root.acquireWorkspaceLifecycleGuard(created.WorkspaceID, workspaceLockShared)
		if err != nil {
			t.Fatal(err)
		}
		defer guard.Close()

		receipt, err := f.root.publishGuardedVersion(t.Context(), guard, workspaceGuardedPublishRequest{
			WorkspaceID:          created.WorkspaceID,
			Owner:                created.Owner,
			Writer:               created.Owner,
			ExpectedHeadRevision: 1,
			Files:                []workspaceStagedFile{{Name: "a.txt", Mode: workspaceblob.File, Body: []byte("alpha")}},
			Limits:               workspacePublishLimits(),
		})
		if !errors.Is(err, injected) || errorCode(err) == contract.ErrorUnavailable {
			t.Fatalf("pre-commit failure = %v, want injected error distinct from unclear commit", err)
		}
		if receipt != (workspaceVersionReceipt{}) {
			t.Fatalf("pre-commit failure returned receipt: %+v", receipt)
		}
		var versions int
		if err := f.store.db.QueryRowContext(t.Context(), `SELECT COUNT(*) FROM workspace_versions WHERE workspace_id=?`, created.WorkspaceID).Scan(&versions); err != nil || versions != 1 {
			t.Fatalf("versions after pre-commit failure = %d, %v; want 1", versions, err)
		}
		assertUnknownRemnantIntact(t, remnantPath, remnantInfo, "keep")
	})

	t.Run("canceled_before_commit", func(t *testing.T) {
		f := newWorkspaceFixture(t)
		created, _, err := f.root.createEmpty(t.Context(), workspaceRequest())
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		f.store.reconfigurationHook = func(point string) error {
			if point == "workspace_publish_recorded" {
				cancel()
			}
			return nil
		}
		guard, err := f.root.acquireWorkspaceLifecycleGuard(created.WorkspaceID, workspaceLockShared)
		if err != nil {
			t.Fatal(err)
		}
		defer guard.Close()

		receipt, err := f.root.publishGuardedVersion(ctx, guard, workspaceGuardedPublishRequest{
			WorkspaceID:          created.WorkspaceID,
			Owner:                created.Owner,
			Writer:               created.Owner,
			ExpectedHeadRevision: 1,
			Files:                []workspaceStagedFile{{Name: "b.txt", Mode: workspaceblob.File, Body: []byte("beta")}},
			Limits:               workspacePublishLimits(),
		})
		assertWorkspaceErrorReason(t, err, contract.ErrorUnavailable, "workspace_publish_outcome_unknown")
		if receipt != (workspaceVersionReceipt{}) {
			t.Fatalf("canceled commit returned receipt: %+v", receipt)
		}
		var versions int
		if err := f.store.db.QueryRowContext(t.Context(), `SELECT COUNT(*) FROM workspace_versions WHERE workspace_id=?`, created.WorkspaceID).Scan(&versions); err != nil || versions != 1 {
			t.Fatalf("versions after canceled commit = %d, %v; want 1", versions, err)
		}
	})

	t.Run("committed_but_lost_reply", func(t *testing.T) {
		f := newWorkspaceFixture(t)
		created, _, err := f.root.createEmpty(t.Context(), workspaceRequest())
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		lostReply := errors.New("injected lost reply after commit")
		f.store.reconfigurationHook = func(point string) error {
			if point == "workspace_publish_committed" {
				cancel()
				return lostReply
			}
			return nil
		}
		guard, err := f.root.acquireWorkspaceLifecycleGuard(created.WorkspaceID, workspaceLockShared)
		if err != nil {
			t.Fatal(err)
		}
		defer guard.Close()

		receipt, err := f.root.publishGuardedVersion(ctx, guard, workspaceGuardedPublishRequest{
			WorkspaceID:          created.WorkspaceID,
			Owner:                created.Owner,
			Writer:               created.Owner,
			ExpectedHeadRevision: 1,
			Files:                []workspaceStagedFile{{Name: "c.txt", Mode: workspaceblob.File, Body: []byte("gamma")}},
			Limits:               workspacePublishLimits(),
		})
		if err != nil {
			t.Fatalf("committed-but-lost-reply was not settled: %v", err)
		}
		if !receipt.SettledReadback || receipt.HeadRevision != 2 || receipt.ParentVersionID != created.VersionID || receipt.VersionID == "" {
			t.Fatalf("unexpected settled receipt: %+v", receipt)
		}
		var headVersion string
		var headRevision int64
		if err := f.store.db.QueryRowContext(t.Context(), `SELECT version_id, revision FROM workspace_refs WHERE workspace_id=? AND name='head'`, created.WorkspaceID).Scan(&headVersion, &headRevision); err != nil {
			t.Fatal(err)
		}
		if headVersion != receipt.VersionID || headRevision != 2 {
			t.Fatalf("committed head = (%q, %d), want (%q, 2)", headVersion, headRevision, receipt.VersionID)
		}
	})

	t.Run("committed_but_readback_unavailable", func(t *testing.T) {
		f := newWorkspaceFixture(t)
		created, _, err := f.root.createEmpty(t.Context(), workspaceRequest())
		if err != nil {
			t.Fatal(err)
		}
		var held []*sql.Conn
		release := func() {
			for _, conn := range held {
				_ = conn.Close()
			}
			held = nil
		}
		defer release()
		lostReply := errors.New("injected lost reply with saturated read pool")
		f.store.reconfigurationHook = func(point string) error {
			if point != "workspace_publish_committed" {
				return nil
			}
			for range readSnapshotLimit {
				conn, err := f.store.readDB.Conn(t.Context())
				if err != nil {
					t.Fatal(err)
				}
				held = append(held, conn)
			}
			return lostReply
		}
		guard, err := f.root.acquireWorkspaceLifecycleGuard(created.WorkspaceID, workspaceLockShared)
		if err != nil {
			t.Fatal(err)
		}
		defer guard.Close()

		request := workspaceGuardedPublishRequest{
			WorkspaceID:          created.WorkspaceID,
			Owner:                created.Owner,
			Writer:               created.Owner,
			ExpectedHeadRevision: 1,
			Files:                []workspaceStagedFile{{Name: "d.txt", Mode: workspaceblob.File, Body: []byte("delta")}},
			Limits:               workspacePublishLimits(),
		}
		receipt, err := f.root.publishGuardedVersion(t.Context(), guard, request)
		assertWorkspaceErrorReason(t, err, contract.ErrorUnavailable, "workspace_publish_outcome_unknown")
		if !errors.Is(err, lostReply) || receipt != (workspaceVersionReceipt{}) {
			t.Fatalf("unreadable committed outcome = %+v, %v", receipt, err)
		}
		release()
		readHead := func(wantRevision int64, wantVersions int) workspaceHeadState {
			t.Helper()
			var head workspaceHeadState
			var versions int
			err := f.store.db.QueryRowContext(t.Context(), `SELECT r.version_id, r.revision, v.tree_oid, v.tree_sha256, v.tree_bytes,
				(SELECT COUNT(*) FROM workspace_versions WHERE workspace_id=r.workspace_id)
				FROM workspace_refs r JOIN workspace_versions v ON v.workspace_id=r.workspace_id AND v.version_id=r.version_id
				WHERE r.workspace_id=? AND r.name='head'`, created.WorkspaceID).
				Scan(&head.VersionID, &head.Revision, &head.Tree.OID, &head.Tree.SHA256, &head.Tree.Size, &versions)
			if err != nil || head.Revision != wantRevision || versions != wantVersions {
				t.Fatalf("head = %+v, versions = %d, err = %v; want revision %d and %d versions", head, versions, err, wantRevision, wantVersions)
			}
			return head
		}
		v2 := readHead(2, 2)
		if v2.VersionID == "" || v2.VersionID == created.VersionID {
			t.Fatalf("head does not name a new version: %+v", v2)
		}

		// Characterize a later retry after the caller received no version ID.
		// Disable the injected lost reply and acquire a fresh lifecycle guard.
		if err := guard.Close(); err != nil {
			t.Fatal(err)
		}
		retryGuard, err := f.root.acquireWorkspaceLifecycleGuard(created.WorkspaceID, workspaceLockShared)
		if err != nil {
			t.Fatal(err)
		}
		defer retryGuard.Close()
		staged := 0
		f.store.reconfigurationHook = func(point string) error {
			if point == "workspace_publish_staging" {
				staged++
			}
			return nil
		}
		receipt, err = f.root.publishGuardedVersion(t.Context(), retryGuard, request)
		assertWorkspaceErrorReason(t, err, contract.ErrorConflict, "")
		if receipt != (workspaceVersionReceipt{}) || staged != 0 || readHead(2, 2) != v2 {
			t.Fatalf("stale retry returned a receipt, reached staging or changed head: %+v, staged=%d", receipt, staged)
		}

		// Refresh only the expected revision. Identical input currently creates
		// another version with the same tree, rather than replaying V2.
		request.ExpectedHeadRevision = v2.Revision
		receipt, err = f.root.publishGuardedVersion(t.Context(), retryGuard, request)
		if err != nil || staged != 1 || receipt.VersionID == "" || receipt.VersionID == v2.VersionID ||
			receipt.ParentVersionID != v2.VersionID || receipt.Tree != v2.Tree || receipt.HeadRevision != 3 || receipt.SettledReadback {
			t.Fatalf("refreshed retry = %+v, %v, staged=%d; want a distinct V3 of V2 with the same tree", receipt, err, staged)
		}
		v3 := readHead(3, 3)
		if v3.VersionID != receipt.VersionID || v3.Tree != v2.Tree {
			t.Fatalf("refreshed head = %+v; want the new receipt's version and V2's tree", v3)
		}
		original, replayed, err := f.root.createEmpty(t.Context(), workspaceRequest())
		if err != nil || !replayed || original != created {
			t.Fatalf("empty-create replay = %+v, %t, %v; want original V1 creation", original, replayed, err)
		}
		var createReceipts int
		if err := f.store.db.QueryRowContext(t.Context(), `SELECT COUNT(*) FROM workspace_create_receipts`).Scan(&createReceipts); err != nil || createReceipts != 1 {
			t.Fatalf("empty-create receipt count = %d, %v; want 1", createReceipts, err)
		}
	})
}

// TestWorkspaceLifecycleGuardFailsClosedOnMissingParticipationAndRemnants
// verifies that missing, released, mismatched or wrong-mode guards fail closed,
// and that invalid/unowned paths and unknown remnants are never adopted or
// deleted.
func TestWorkspaceLifecycleGuardFailsClosedOnMissingParticipationAndRemnants(t *testing.T) {
	f := newWorkspaceFixture(t)
	reqA := workspaceRequest()
	reqA.IdempotencyKey = "fail-closed-a"
	wsA, _, err := f.root.createEmpty(t.Context(), reqA)
	if err != nil {
		t.Fatal(err)
	}
	reqB := workspaceRequest()
	reqB.IdempotencyKey = "fail-closed-b"
	reqB.Name = "other"
	wsB, _, err := f.root.createEmpty(t.Context(), reqB)
	if err != nil {
		t.Fatal(err)
	}

	otherFixture := newWorkspaceFixture(t)
	otherWS, _, err := otherFixture.root.createEmpty(t.Context(), workspaceRequest())
	if err != nil {
		t.Fatal(err)
	}

	remnantPath, remnantInfo := writeUnknownWorkspaceRemnant(t, f.path, wsA.WorkspaceID, "unknown-entry", "untouched")
	unpublishedDir := filepath.Join(f.path, "workspaces", "workspace_ffffffffffffffffffffffffffffffff")
	if err := os.Mkdir(unpublishedDir, 0o700); err != nil {
		t.Fatal(err)
	}
	unpublishedFile := filepath.Join(unpublishedDir, "remnant.txt")
	if err := os.WriteFile(unpublishedFile, []byte("keep-unpublished"), 0o600); err != nil {
		t.Fatal(err)
	}
	unpublishedInfo, err := os.Lstat(unpublishedFile)
	if err != nil {
		t.Fatal(err)
	}

	publishReq := workspaceGuardedPublishRequest{
		WorkspaceID:          wsA.WorkspaceID,
		Owner:                wsA.Owner,
		Writer:               wsA.Owner,
		ExpectedHeadRevision: 1,
		Files:                []workspaceStagedFile{{Name: "x.txt", Mode: workspaceblob.File, Body: []byte("nope")}},
		Limits:               workspacePublishLimits(),
	}

	// Nil guard fails closed.
	if receipt, err := f.root.publishGuardedVersion(t.Context(), nil, publishReq); errorCode(err) != contract.ErrorConflict || receipt != (workspaceVersionReceipt{}) {
		t.Fatalf("nil guard publish = %+v, %v; want conflict", receipt, err)
	}

	// Released guard fails closed.
	releasedGuard, err := f.root.acquireWorkspaceLifecycleGuard(wsA.WorkspaceID, workspaceLockShared)
	if err != nil {
		t.Fatal(err)
	}
	if err := releasedGuard.Close(); err != nil {
		t.Fatal(err)
	}
	if receipt, err := f.root.publishGuardedVersion(t.Context(), releasedGuard, publishReq); errorCode(err) != contract.ErrorConflict || receipt != (workspaceVersionReceipt{}) {
		t.Fatalf("released guard publish = %+v, %v; want conflict", receipt, err)
	}

	// Guard for a different Workspace fails closed.
	wrongWSGuard, err := f.root.acquireWorkspaceLifecycleGuard(wsB.WorkspaceID, workspaceLockShared)
	if err != nil {
		t.Fatal(err)
	}
	defer wrongWSGuard.Close()
	if receipt, err := f.root.publishGuardedVersion(t.Context(), wrongWSGuard, publishReq); errorCode(err) != contract.ErrorConflict || receipt != (workspaceVersionReceipt{}) {
		t.Fatalf("wrong-workspace guard publish = %+v, %v; want conflict", receipt, err)
	}

	// Guard from a different root fails closed.
	wrongRootGuard, err := otherFixture.root.acquireWorkspaceLifecycleGuard(otherWS.WorkspaceID, workspaceLockShared)
	if err != nil {
		t.Fatal(err)
	}
	defer wrongRootGuard.Close()
	if receipt, err := f.root.publishGuardedVersion(t.Context(), wrongRootGuard, publishReq); errorCode(err) != contract.ErrorConflict || receipt != (workspaceVersionReceipt{}) {
		t.Fatalf("wrong-root guard publish = %+v, %v; want conflict", receipt, err)
	}

	// Shared guard fails exclusive participation check.
	if err := wrongWSGuard.verifyHeld(f.root, wsB.WorkspaceID, true); errorCode(err) != contract.ErrorConflict {
		t.Fatalf("shared guard passed exclusive check: %v", err)
	}

	// Nil exclusive action fails closed.
	if err := f.root.withExclusiveWorkspaceGuard(wsA.WorkspaceID, nil); errorCode(err) != contract.ErrorInvalidRequest {
		t.Fatalf("nil exclusive action = %v, want invalid_request", err)
	}

	// Invalid ID and missing Workspace directory fail closed without creating anything.
	if _, err := f.root.acquireWorkspaceLifecycleGuard("not-a-workspace-id", workspaceLockShared); errorCode(err) != contract.ErrorInvalidRequest {
		t.Fatalf("invalid ID guard = %v, want invalid_request", err)
	}
	missingID := "workspace_00000000000000000000000000000000"
	if _, err := f.root.acquireWorkspaceLifecycleGuard(missingID, workspaceLockShared); errorCode(err) != contract.ErrorNotFound {
		t.Fatalf("missing workspace guard = %v, want not_found", err)
	}
	if _, err := os.Lstat(filepath.Join(f.path, "workspaces", missingID)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("missing workspace acquisition created entry: %v", err)
	}

	// Symlink, regular file, and non-private directory entries fail closed without modification.
	symlinkID := "workspace_11111111111111111111111111111111"
	symlinkPath := filepath.Join(f.path, "workspaces", symlinkID)
	symlinkTarget := t.TempDir()
	if err := os.Symlink(symlinkTarget, symlinkPath); err != nil {
		t.Fatal(err)
	}
	if _, err := f.root.acquireWorkspaceLifecycleGuard(symlinkID, workspaceLockExclusive); errorCode(err) != contract.ErrorConflict {
		t.Fatalf("symlink guard = %v, want conflict", err)
	}
	if info, err := os.Lstat(symlinkPath); err != nil || info.Mode()&os.ModeSymlink == 0 {
		t.Fatalf("symlink guard refusal modified symlink: %v, %v", info, err)
	}

	fileID := "workspace_22222222222222222222222222222222"
	filePath := filepath.Join(f.path, "workspaces", fileID)
	if err := os.WriteFile(filePath, []byte("stray-file"), 0o600); err != nil {
		t.Fatal(err)
	}
	fileInfo, err := os.Lstat(filePath)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.root.acquireWorkspaceLifecycleGuard(fileID, workspaceLockExclusive); errorCode(err) != contract.ErrorConflict {
		t.Fatalf("regular-file guard = %v, want conflict", err)
	}
	assertUnknownRemnantIntact(t, filePath, fileInfo, "stray-file")

	wideID := "workspace_33333333333333333333333333333333"
	widePath := filepath.Join(f.path, "workspaces", wideID)
	if err := os.Mkdir(widePath, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(widePath, 0o755); err != nil {
		t.Fatal(err)
	}
	if _, err := f.root.acquireWorkspaceLifecycleGuard(wideID, workspaceLockExclusive); errorCode(err) != contract.ErrorConflict {
		t.Fatalf("non-private dir guard = %v, want conflict", err)
	}
	if info, err := os.Lstat(widePath); err != nil || info.Mode().Perm() != 0o755 {
		t.Fatalf("non-private dir guard refusal modified mode: %v, %v", info, err)
	}

	// Unknown remnants inside wsA and in an unpublished directory stay untouched.
	assertUnknownRemnantIntact(t, remnantPath, remnantInfo, "untouched")
	assertUnknownRemnantIntact(t, unpublishedFile, unpublishedInfo, "keep-unpublished")
}

// TestWorkspaceLifecycleGuardDefersCloseAcrossCommitAndReadback proves that a
// concurrent or in-hook Close after the last pre-commit validation refuses new
// uses immediately, keeps the directory flock held through SQLite commit and
// uncertain-commit readback (keeping exclusive acquisition busy), and releases
// the flock cleanly once the active operation settles without double close.
func TestWorkspaceLifecycleGuardDefersCloseAcrossCommitAndReadback(t *testing.T) {
	for _, lostReply := range []bool{false, true} {
		name := "commit"
		if lostReply {
			name = "uncertain_commit_readback"
		}
		t.Run(name, func(t *testing.T) {
			f := newWorkspaceFixture(t)
			created, _, err := f.root.createEmpty(t.Context(), workspaceRequest())
			if err != nil {
				t.Fatal(err)
			}
			competingStore, err := openTestStore(t, f.database, StoreOptions{})
			if err != nil {
				t.Fatal(err)
			}
			defer competingStore.Close()
			competingRoot, err := competingStore.openWorkspaceRoot(t.Context(), f.path)
			if err != nil {
				t.Fatal(err)
			}
			defer competingRoot.Close()

			guard, err := f.root.acquireWorkspaceLifecycleGuard(created.WorkspaceID, workspaceLockShared)
			if err != nil {
				t.Fatal(err)
			}
			defer guard.Close()

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			atRecorded := make(chan struct{})
			allowCommit := make(chan struct{})
			atCommitted := make(chan struct{})
			allowReadback := make(chan struct{})
			var allowCommitOnce, allowReadbackOnce sync.Once
			unblockCommit := func() { allowCommitOnce.Do(func() { close(allowCommit) }) }
			unblockReadback := func() { allowReadbackOnce.Do(func() { close(allowReadback) }) }
			injectedLostReply := errors.New("injected lost reply while guard is closing")

			f.store.reconfigurationHook = func(point string) error {
				switch point {
				case "workspace_publish_recorded":
					if lostReply {
						// Closing directly inside the active hook must not deadlock.
						if err := guard.Close(); err != nil {
							return err
						}
					}
					close(atRecorded)
					<-allowCommit
				case "workspace_publish_committed":
					if lostReply {
						cancel()
						close(atCommitted)
						<-allowReadback
						return injectedLostReply
					}
				}
				return nil
			}

			type publishOutcome struct {
				receipt workspaceVersionReceipt
				err     error
			}
			done := make(chan publishOutcome, 1)
			go func() {
				receipt, err := f.root.publishGuardedVersion(ctx, guard, workspaceGuardedPublishRequest{
					WorkspaceID:          created.WorkspaceID,
					Owner:                created.Owner,
					Writer:               created.Owner,
					ExpectedHeadRevision: 1,
					Files:                []workspaceStagedFile{{Name: "pinned.txt", Mode: workspaceblob.File, Body: []byte("pinned through commit")}},
					Limits:               workspacePublishLimits(),
				})
				done <- publishOutcome{receipt: receipt, err: err}
			}()
			waited := false
			defer func() {
				unblockCommit()
				unblockReadback()
				if !waited {
					<-done
				}
			}()

			select {
			case <-atRecorded:
			case outcome := <-done:
				waited = true
				t.Fatalf("publish ended before workspace_publish_recorded: receipt=%+v err=%v", outcome.receipt, outcome.err)
			}

			if !lostReply {
				// Concurrent Close after the last validation must not wait for SQLite.
				if err := guard.Close(); err != nil {
					t.Fatalf("concurrent Close at recorded: %v", err)
				}
			}

			// No new use is admitted once closing.
			if err := guard.verifyHeld(f.root, created.WorkspaceID, false); errorCode(err) != contract.ErrorConflict {
				t.Fatalf("verifyHeld while closing = %v, want conflict", err)
			}
			if receipt, err := f.root.publishGuardedVersion(t.Context(), guard, workspaceGuardedPublishRequest{
				WorkspaceID:          created.WorkspaceID,
				Owner:                created.Owner,
				Writer:               created.Owner,
				ExpectedHeadRevision: 1,
				Files:                []workspaceStagedFile{{Name: "second.txt", Mode: workspaceblob.File, Body: []byte("must refuse")}},
				Limits:               workspacePublishLimits(),
			}); errorCode(err) != contract.ErrorConflict || receipt != (workspaceVersionReceipt{}) {
				t.Fatalf("new publish on closing guard = %+v, %v; want conflict", receipt, err)
			}

			// Exclusive acquisition stays busy before SQLite commit settles.
			cleanupRan := false
			err = competingRoot.withExclusiveWorkspaceGuard(created.WorkspaceID, func(*workspaceLifecycleGuard) error {
				cleanupRan = true
				return nil
			})
			assertWorkspaceErrorReason(t, err, contract.ErrorUnavailable, "workspace_lifecycle_lock_busy")
			if cleanupRan {
				t.Fatal("exclusive cleanup ran while closing guard still had active commit")
			}

			unblockCommit()

			if lostReply {
				select {
				case <-atCommitted:
				case outcome := <-done:
					waited = true
					t.Fatalf("publish ended before workspace_publish_committed: receipt=%+v err=%v", outcome.receipt, outcome.err)
				}
				// Exclusive acquisition must still remain busy until readback settles.
				err = competingRoot.withExclusiveWorkspaceGuard(created.WorkspaceID, func(*workspaceLifecycleGuard) error {
					cleanupRan = true
					return nil
				})
				assertWorkspaceErrorReason(t, err, contract.ErrorUnavailable, "workspace_lifecycle_lock_busy")
				if cleanupRan {
					t.Fatal("exclusive cleanup ran while uncertain-commit readback was still active")
				}
				if err := guard.verifyHeld(f.root, created.WorkspaceID, false); errorCode(err) != contract.ErrorConflict {
					t.Fatalf("verifyHeld during closing readback = %v, want conflict", err)
				}
				unblockReadback()
			}

			outcome := <-done
			waited = true
			if outcome.err != nil {
				t.Fatalf("guarded publish failed while closing: %v", outcome.err)
			}
			if outcome.receipt.HeadRevision != 2 || outcome.receipt.ParentVersionID != created.VersionID || outcome.receipt.SettledReadback != lostReply {
				t.Fatalf("unexpected settled receipt: %+v (want settledReadback=%t)", outcome.receipt, lostReply)
			}

			// Once outcome is settled and the active use ended, exclusive succeeds.
			exclusiveAfterSettle := false
			if err := competingRoot.withExclusiveWorkspaceGuard(created.WorkspaceID, func(*workspaceLifecycleGuard) error {
				exclusiveAfterSettle = true
				return nil
			}); err != nil || !exclusiveAfterSettle {
				t.Fatalf("exclusive after settled outcome = %v, ran=%t", err, exclusiveAfterSettle)
			}
			// Repeated Close is idempotent and never double-closes handles.
			if err := guard.Close(); err != nil {
				t.Fatalf("repeated Close after deferred release: %v", err)
			}
		})
	}

	t.Run("exclusive_callback_defers_close", func(t *testing.T) {
		f := newWorkspaceFixture(t)
		created, _, err := f.root.createEmpty(t.Context(), workspaceRequest())
		if err != nil {
			t.Fatal(err)
		}
		competingStore, err := openTestStore(t, f.database, StoreOptions{})
		if err != nil {
			t.Fatal(err)
		}
		defer competingStore.Close()
		competingRoot, err := competingStore.openWorkspaceRoot(t.Context(), f.path)
		if err != nil {
			t.Fatal(err)
		}
		defer competingRoot.Close()

		var captured *workspaceLifecycleGuard
		if err := f.root.withExclusiveWorkspaceGuard(created.WorkspaceID, func(guard *workspaceLifecycleGuard) error {
			captured = guard
			if err := guard.Close(); err != nil {
				return fmt.Errorf("close inside exclusive callback: %w", err)
			}
			if err := guard.verifyHeld(f.root, created.WorkspaceID, true); errorCode(err) != contract.ErrorConflict {
				return fmt.Errorf("verifyHeld after close inside exclusive callback = %v, want conflict", err)
			}
			if g, err := competingRoot.acquireWorkspaceLifecycleGuard(created.WorkspaceID, workspaceLockShared); err == nil {
				_ = g.Close()
				return fmt.Errorf("competing shared lock unexpectedly succeeded while exclusive callback active")
			} else if errorCode(err) != contract.ErrorUnavailable {
				return fmt.Errorf("competing shared lock while exclusive callback active = %v, want unavailable", err)
			}
			if g, err := competingRoot.acquireWorkspaceLifecycleGuard(created.WorkspaceID, workspaceLockExclusive); err == nil {
				_ = g.Close()
				return fmt.Errorf("competing exclusive lock unexpectedly succeeded while exclusive callback active")
			} else if errorCode(err) != contract.ErrorUnavailable {
				return fmt.Errorf("competing exclusive lock while exclusive callback active = %v, want unavailable", err)
			}
			return nil
		}); err != nil {
			t.Fatalf("withExclusiveWorkspaceGuard: %v", err)
		}

		// Exclusive lock is released once the callback finishes, and extra Close is a no-op.
		exclusiveAfterCallback := false
		if err := competingRoot.withExclusiveWorkspaceGuard(created.WorkspaceID, func(*workspaceLifecycleGuard) error {
			exclusiveAfterCallback = true
			return nil
		}); err != nil || !exclusiveAfterCallback {
			t.Fatalf("exclusive after callback ended = %v, ran=%t", err, exclusiveAfterCallback)
		}
		if err := captured.Close(); err != nil {
			t.Fatalf("repeated Close on exclusive guard: %v", err)
		}
	})
}
