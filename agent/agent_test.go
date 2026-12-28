//go:build darwin || linux

package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Derek-X-Wang/wefty/contract"
	"github.com/Derek-X-Wang/wefty/fabric"
	"github.com/Derek-X-Wang/wefty/fabric/plain"
	"github.com/Derek-X-Wang/wefty/internal/durable"
	"github.com/Derek-X-Wang/wefty/internal/testwait"
	"github.com/Derek-X-Wang/wefty/l1"
	workloadrunner "github.com/Derek-X-Wang/wefty/runner"
	processrunner "github.com/Derek-X-Wang/wefty/runner/process"
)

var (
	agentHelperPath        string
	agentBinaryPath        string
	controlPlanePath       string
	echoServiceBinaryPath  string
	agentTestGoEnvironment map[string]string
)

func TestMain(main *testing.M) {
	// Startup collectors, wrappers and subprocesses must share only test temp.
	tempRoot := os.Getenv("WEFTY_EXEC_TEMP_ROOT")
	ownsTempRoot := tempRoot == ""
	if ownsTempRoot {
		var err error
		tempRoot, err = os.MkdirTemp("", "wefty-agent-exec-temp-")
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		if err := os.Setenv("WEFTY_EXEC_TEMP_ROOT", tempRoot); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
	}
	// Test stores open without F_FULLFSYNC: it makes this suite much slower on
	// darwin and proves nothing a test asserts, since no test cuts power. The
	// binaries built below are production builds and keep it (#599).
	durable.DisableSQLiteFullFsyncForTests()
	// Failure-path children execute this same test binary. Reuse the parent's
	// four helpers instead of starting another compiler/linker job during a
	// timed cleanup proof. The parent owns their directory until children join.
	directory := os.Getenv("WEFTY_AGENT_TEST_BINARIES")
	if os.Getenv("AGENT_EXEC_SWEEP_HELPER") != "" {
		// The exec wrapper deliberately removes WEFTY_* from its command.
		directory = os.Getenv("AGENT_EXEC_SWEEP_BINARIES")
	}
	inherited := directory != "" && (os.Getenv("WEFTY_PRE_ADMISSION_FAILURE_CHILD") == "1" || os.Getenv("WEFTY_RELEASE_CLEANUP_CHILD") == "1" || os.Getenv("AGENT_EXEC_SWEEP_HELPER") != "")
	if !inherited {
		var err error
		directory, err = os.MkdirTemp("", "wefty-agent-test-")
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
	}
	// Pin Go's real cache, workspace and env-file paths before changing HOME.
	// Both these builds and the later conformance CLI build inherit them;
	// otherwise an unconfigured caller puts a module cache in our fake home.
	// Failure-path children inherit these values and must not invoke Go.
	if !inherited {
		output, err := exec.Command("go", "env", "-json", "GOCACHE", "GOMODCACHE", "GOPATH", "GOENV").CombinedOutput()
		if err != nil {
			fmt.Fprintf(os.Stderr, "resolve test Go environment: %v\n%s", err, output)
			os.Exit(1)
		}
		if err := json.Unmarshal(output, &agentTestGoEnvironment); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		for key, value := range agentTestGoEnvironment {
			if err := os.Setenv(key, value); err != nil {
				fmt.Fprintln(os.Stderr, err)
				os.Exit(1)
			}
		}
	}
	// Isolate even a future subprocess that bypasses startManagedProcess.
	// Observe only this disposable default root, never the owner's state.
	canonicalDirectory, err := filepath.EvalSymlinks(directory)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	home := filepath.Join(canonicalDirectory, "home")
	if err := os.MkdirAll(home, 0o700); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	for key, value := range map[string]string{"HOME": home, "XDG_STATE_HOME": filepath.Join(home, ".local", "state")} {
		if err := os.Setenv(key, value); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
	}
	defaultRoot, err := DefaultManagedRootDirectory()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	agentHelperPath = filepath.Join(directory, "processhelper")
	agentBinaryPath = filepath.Join(directory, "wefty-agent")
	controlPlanePath = filepath.Join(directory, "wefty-l1")
	echoServiceBinaryPath = filepath.Join(directory, "wefty-echo-service")
	for _, build := range []struct {
		name, output, pkg string
	}{
		{name: "process helper", output: agentHelperPath, pkg: "github.com/Derek-X-Wang/wefty/runner/process/testdata/processhelper"},
		{name: "agent", output: agentBinaryPath, pkg: "github.com/Derek-X-Wang/wefty/cmd/wefty-agent"},
		{name: "control plane", output: controlPlanePath, pkg: "github.com/Derek-X-Wang/wefty/cmd/wefty-l1"},
		{name: "echo service", output: echoServiceBinaryPath, pkg: "github.com/Derek-X-Wang/wefty/cmd/wefty-echo-service"},
	} {
		if inherited {
			info, err := os.Stat(build.output)
			if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0o111 == 0 {
				fmt.Fprintf(os.Stderr, "inherited %s helper unavailable: %v\n", build.name, err)
				os.Exit(1)
			}
			continue
		}
		command := exec.Command("go", "build", "-o", build.output, build.pkg)
		if output, buildErr := command.CombinedOutput(); buildErr != nil {
			fmt.Fprintf(os.Stderr, "build %s: %v\n%s", build.name, buildErr, output)
			os.Exit(1)
		}
	}
	code := main.Run()
	if _, err := os.Lstat(defaultRoot); !errors.Is(err, os.ErrNotExist) {
		fmt.Fprintf(os.Stderr, "test isolation regression: default managed root %q was touched (stat: %v); pass a temporary --managed-root\n", defaultRoot, err)
		code = 1
	}
	for _, path := range agentTestFakeHomeGoPaths(home) {
		if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
			fmt.Fprintf(os.Stderr, "test isolation regression: Go state appeared under fake HOME at %q (stat: %v)\n", path, err)
			code = 1
		}
	}
	if err := removeOwnedAgentTestHelpers(directory, inherited); err != nil && code == 0 {
		fmt.Fprintln(os.Stderr, err)
		code = 1
	}
	if ownsTempRoot {
		_ = os.RemoveAll(tempRoot)
	}
	os.Exit(code)
}

func removeOwnedAgentTestHelpers(directory string, inherited bool) error {
	if inherited {
		return nil
	}
	return os.RemoveAll(directory)
}

func TestAgentTakesStableNodeLockBeforeOpeningSpool(t *testing.T) {
	assertAgentTakesStableNodeLockBeforeOpeningSpool(t)
}

type priorBootReaperFunc func(context.Context, workloadrunner.PriorBootReapRequest) (workloadrunner.ReapReceipt, error)

func (reaper priorBootReaperFunc) ReapPriorBoot(ctx context.Context, request workloadrunner.PriorBootReapRequest) (workloadrunner.ReapReceipt, error) {
	return reaper(ctx, request)
}

func TestPriorBootReaperDispatchesOnlyRemovalKind(t *testing.T) {
	calls := map[string]int{}
	reapers := map[string]workloadrunner.PriorBootReaper{
		contract.JobKindProcess: priorBootReaperFunc(func(context.Context, workloadrunner.PriorBootReapRequest) (workloadrunner.ReapReceipt, error) {
			calls[contract.JobKindProcess]++
			return workloadrunner.ReapReceipt{RuntimeQuiesced: true, Evidence: workloadrunner.ReapEvidencePriorBootGuardian}, nil
		}),
		contract.JobKindOCI: priorBootReaperFunc(func(context.Context, workloadrunner.PriorBootReapRequest) (workloadrunner.ReapReceipt, error) {
			calls[contract.JobKindOCI]++
			return workloadrunner.ReapReceipt{RuntimeQuiesced: true, Evidence: workloadrunner.ReapEvidencePriorBootOCISweep}, nil
		}),
	}
	request := workloadrunner.PriorBootReapRequest{NodeID: "node", JobID: "job", PriorBootSessionID: "old", CurrentBootSessionID: "new"}

	receipt, err := reapPriorBootForKind(t.Context(), reapers, contract.JobKindOCI, request)
	if err != nil || receipt.Evidence != workloadrunner.ReapEvidencePriorBootOCISweep {
		t.Fatalf("OCI prior-boot receipt = %+v err=%v", receipt, err)
	}
	if calls[contract.JobKindOCI] != 1 || calls[contract.JobKindProcess] != 0 {
		t.Fatalf("prior-boot reaper calls = %+v, want only OCI", calls)
	}
	if _, err := reapPriorBootForKind(t.Context(), reapers, "future.microvm", request); !errors.Is(err, workloadrunner.ErrPriorBootEvidenceUnavailable) {
		t.Fatalf("missing-kind prior-boot error = %v", err)
	}
	if calls[contract.JobKindOCI] != 1 || calls[contract.JobKindProcess] != 0 {
		t.Fatalf("unsupported kind crossed runtime authority: %+v", calls)
	}
}

func assertAgentTakesStableNodeLockBeforeOpeningSpool(t *testing.T) {
	t.Helper()
	directory := t.TempDir()
	network := plain.NewNetwork()
	handoffRoot := t.TempDir()
	newAgent := func(bootSessionID string) (*Agent, error) {
		return New(Config{
			HandoffRoot:         handoffRoot,
			Fabric:              network.NewFabric(fabric.Identity{NodeID: "fabric-" + bootSessionID}),
			ControlPlaneAddress: "wefty://control-plane",
			NodeID:              "stable-node", BootSessionID: bootSessionID, Version: "test",
			LogSpoolDirectory: directory,
		})
	}

	first, err := newAgent("boot-1")
	if err != nil {
		t.Fatal(err)
	}
	second, err := newAgent("boot-2")
	if second != nil {
		second.Close()
		t.Fatal("second agent acquired the same stable-node lock")
	}
	if err == nil || !strings.Contains(err.Error(), "already active") {
		t.Fatalf("second New error = %v, want stable-node lock refusal", err)
	}
	claim := spoolTestClaim("attempt-takeover")
	if err := first.logSpool.ensureAttempt(context.Background(), claim); err != nil {
		t.Fatal(err)
	}
	if err := first.logSpool.append(context.Background(), spoolTestEvent(claim.Lease.AttemptID, contract.LogStdout, 0, "pending")); err != nil {
		t.Fatal(err)
	}
	first.Close()

	restarted, err := newAgent("boot-3")
	if err != nil {
		t.Fatalf("lock did not release with the first agent: %v", err)
	}
	pending, err := restarted.logSpool.pending(context.Background(), claim.Lease.AttemptID, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(pending) != 1 || string(pending[0].Bytes) != "pending" {
		t.Fatalf("takeover changed pending evidence: %#v", pending)
	}
	if _, acknowledged, err := restarted.logSpool.highWater(context.Background(), claim.Lease.AttemptID, contract.LogStdout); err != nil || acknowledged {
		t.Fatalf("takeover acknowledgement = (present=%t, err=%v), want absent", acknowledged, err)
	}
	restarted.Close()
}

func TestMissingWorkloadRuntimeDoesNotAffectProcessSibling(t *testing.T) {
	process := &countingProcessRunner{}
	a := &Agent{
		runtimes: testRuntimeSet(process),
		capabilities: newCapabilityState(map[string]bool{
			"kind:process": true, "kind:future.microvm": true,
		}, nil, systemClock{}, 0, nil),
	}
	result, err := a.runWorkload(context.Background(), l1.Claim{Job: l1.Job{Spec: contract.JobSpec{Kind: "future.microvm", Class: contract.JobClassOneShot}}})
	var executionError *contract.ExecutionError
	if !errors.As(err, &executionError) {
		t.Fatalf("runWorkload() error = %v, want ExecutionError", err)
	}
	if executionError.Code() != contract.ErrorUnsupportedKind || result.SpawnError == nil || result.SpawnError.Code != contract.SpawnFailureUnsupportedKind {
		t.Fatalf("error/result = %q/%#v", executionError.Code(), result)
	}
	if process.calls != 0 {
		t.Fatalf("missing future adapter called process sibling %d times", process.calls)
	}
	sibling := l1.Claim{
		Job:   l1.Job{JobID: "process-sibling", Spec: contract.JobSpec{Kind: contract.JobKindProcess, Class: contract.JobClassOneShot}},
		Lease: l1.AttemptLease{AttemptID: "process-sibling-attempt"},
	}
	result, err = a.runWorkload(context.Background(), sibling)
	if err != nil || result.ExitCode == nil || *result.ExitCode != 0 || process.calls != 1 {
		t.Fatalf("process sibling after missing adapter = (%#v, %v), calls=%d", result, err, process.calls)
	}
}

func TestRunWorkloadRedactsSensitiveEnvironmentFromLogEvents(t *testing.T) {
	var payload []byte
	a := &Agent{
		runtimes: testRuntimeSet(emittingRunner{}),
		outputSinkFactory: func(l1.Claim) processrunner.OutputSink {
			return processrunner.OutputSinkFunc(func(_ context.Context, event contract.LogEvent) error {
				payload = append(payload, event.Bytes...)
				return nil
			})
		},
	}
	claim := l1.Claim{
		Job: l1.Job{Spec: contract.JobSpec{
			Kind:      "process",
			Class:     contract.JobClassOneShot,
			Execution: contract.ExecutionSpec{SensitiveEnv: map[string]string{contract.EnvRunToken: "wrun_log_secret"}},
		}},
		Lease: l1.AttemptLease{AttemptID: "attempt-redaction"},
	}
	result, err := a.runWorkload(context.Background(), claim)
	if err != nil || result.ExitCode == nil || *result.ExitCode != 0 {
		t.Fatalf("runWorkload() = (%#v, %v)", result, err)
	}
	if got, want := string(payload), "before [REDACTED] after"; got != want {
		t.Fatalf("redacted log payload = %q, want %q", got, want)
	}
}

func TestRunWorkloadReportsOutputFinalizationFailureInsteadOfExitZero(t *testing.T) {
	a := &Agent{
		runtimes: testRuntimeSet(bufferedOutputRunner{}),
		outputSinkFactory: func(l1.Claim) processrunner.OutputSink {
			return processrunner.OutputSinkFunc(func(context.Context, contract.LogEvent) error {
				return errors.New("durable output unavailable")
			})
		},
	}
	claim := l1.Claim{
		Job: l1.Job{Spec: contract.JobSpec{
			Kind:      "process",
			Class:     contract.JobClassOneShot,
			Execution: contract.ExecutionSpec{SensitiveEnv: map[string]string{contract.EnvRunToken: "long-secret-value"}},
		}},
		Lease: l1.AttemptLease{AttemptID: "attempt-output-finalization"},
	}
	result, err := a.runWorkload(context.Background(), claim)
	if err == nil || !strings.Contains(err.Error(), "flush redacted output") {
		t.Fatalf("runWorkload error = %v, want redaction flush failure", err)
	}
	if result.OutputError == "" || result.ExitCode != nil {
		t.Fatalf("runWorkload result = %#v, want only output_error", result)
	}
	if completed := toL1Result(result); completed.OutputError == "" || completed.ExitCode != nil {
		t.Fatalf("L1 completion result = %#v, want output failure", completed)
	}
}

func TestRedactionFlushRetainsTailUntilDurableSinkAcceptsIt(t *testing.T) {
	sink := &failOnceOutputSink{err: context.DeadlineExceeded}
	redacting := newRedactingOutputSink(sink, map[string]string{"secret": "tail-secret"})
	if err := redacting.WriteOutput(t.Context(), contract.LogEvent{
		AttemptID: "attempt-redaction-retry", Stream: contract.LogStdout, Bytes: []byte("tail-secret"),
	}); err != nil {
		t.Fatal(err)
	}
	if err := redacting.Flush(t.Context()); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("first flush = %v, want deadline", err)
	}
	if err := redacting.Flush(t.Context()); err != nil {
		t.Fatalf("retry flush = %v", err)
	}
	if len(sink.events) != 1 || sink.events[0].Sequence != 0 || string(sink.events[0].Bytes) != "[REDACTED]" {
		t.Fatalf("retried redacted events = %#v", sink.events)
	}
}

type failOnceOutputSink struct {
	err    error
	events []contract.LogEvent
}

func (sink *failOnceOutputSink) WriteOutput(_ context.Context, event contract.LogEvent) error {
	if sink.err != nil {
		err := sink.err
		sink.err = nil
		return err
	}
	sink.events = append(sink.events, event)
	return nil
}

func TestToL1ResultPreservesIncompleteOCILogEvidence(t *testing.T) {
	exitCode := 7
	result := toL1Result(contract.ProcessResult{ExitCode: &exitCode, DiskExhausted: true, LogEvidenceIncomplete: true})
	if result.ExitCode == nil || *result.ExitCode != exitCode || !result.DiskExhausted || !result.LogEvidenceIncomplete {
		t.Fatalf("L1 completion result = %#v", result)
	}
}

func TestConsoleMirrorFailurePolicyDependsOnWorkloadClass(t *testing.T) {
	assertConsoleMirrorFailurePolicyByClass(t)
}

func assertConsoleMirrorFailurePolicyByClass(t *testing.T) {
	t.Helper()
	mirrorErr := errors.New("console unavailable")
	// #83 made a managed resource mandatory for service jobs, so this test
	// needs a real managed root to reach the console-mirror policy it is
	// actually about.
	// EvalSymlinks because the guardrails refuse a symlink anywhere in the
	// managed ancestry, and macOS TempDir sits under /var -> /private/var.
	resolvedRoot, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	managedResource, err := initializeManagedResource(resolvedRoot, "console-mirror-node", "boot-console-mirror", nil)
	if err != nil {
		t.Fatal(err)
	}
	newAgent := func(logs *[]string) *Agent {
		return &Agent{
			runtimes:        testRuntimeSet(emittingRunner{}),
			managedResource: managedResource,
			outputSinkFactory: func(l1.Claim) processrunner.OutputSink {
				return processrunner.OutputSinkFunc(func(context.Context, contract.LogEvent) error { return mirrorErr })
			},
			logf: func(format string, values ...any) {
				*logs = append(*logs, fmt.Sprintf(format, values...))
			},
		}
	}
	claim := l1.Claim{
		Job: l1.Job{
			JobID: "job-console-mirror",
			Spec:  contract.JobSpec{Kind: "process", Class: contract.JobClassService},
		},
		Lease: l1.AttemptLease{AttemptID: "service-console-best-effort"},
	}
	var logs []string
	result, err := newAgent(&logs).runWorkload(context.Background(), claim)
	if err != nil || result.ExitCode == nil || *result.ExitCode != 0 {
		t.Fatalf("service console failure runWorkload() = (%#v, %v)", result, err)
	}
	if len(logs) == 0 || !strings.Contains(logs[0], mirrorErr.Error()) {
		t.Fatalf("service console failure logs = %#v", logs)
	}

	claim.Job.Spec.Class = contract.JobClassOneShot
	logs = nil
	result, err = newAgent(&logs).runWorkload(context.Background(), claim)
	if !errors.Is(err, mirrorErr) {
		t.Fatalf("one-shot console failure runWorkload() error = %v, want %v", err, mirrorErr)
	}
	if result.ExitCode != nil {
		t.Fatalf("one-shot console failure result = %#v, want producer stopped", result)
	}
	if len(logs) != 0 {
		t.Fatalf("one-shot console failure was downgraded: logs=%#v", logs)
	}
}

func TestNewBuildsRegistrationFromStableAndBootMetadata(t *testing.T) {
	participant := plain.NewNetwork().NewFabric(fabric.Identity{NodeID: "fabric-node", Tags: []string{l1.DefaultAgentPrincipalTag}})
	resolvedRoot, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	nodeAgent, err := New(Config{
		HandoffRoot: t.TempDir(),
		Fabric:      participant, ControlPlaneAddress: "127.0.0.1:1",
		NodeID: "stable-node", BootSessionID: "boot-session", Version: "v1.2.3",
		OS: "test-os", Architecture: "test-arch",
		Capabilities:      map[string]bool{"kind:process": true},
		LogSpoolDirectory: t.TempDir(), ManagedRootDirectory: filepath.Join(resolvedRoot, "state"),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer nodeAgent.Close()
	got := nodeAgent.registration
	if got.NodeID != "stable-node" || got.BootSessionID != "boot-session" || got.OS != "test-os" || got.Architecture != "test-arch" || got.AgentVersion != "v1.2.3" {
		t.Fatalf("registration = %#v", got)
	}
	if len(got.Capabilities) != 1 || !got.Capabilities["kind:process"] {
		t.Fatalf("capabilities = %#v", got.Capabilities)
	}
	if got.RootInstanceID == "" {
		t.Fatal("registration omitted the managed-root instance ID")
	}
}

func TestNewWithNilCapabilitiesAdvertisesNothing(t *testing.T) {
	participant := plain.NewNetwork().NewFabric(fabric.Identity{NodeID: "fabric-node", Tags: []string{l1.DefaultAgentPrincipalTag}})
	nodeAgent, err := New(Config{
		HandoffRoot: t.TempDir(),
		Fabric:      participant, ControlPlaneAddress: "127.0.0.1:1",
		NodeID: "stable-node", BootSessionID: "boot-session", Version: "test",
		LogSpoolDirectory: t.TempDir(),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer nodeAgent.Close()
	if len(nodeAgent.registration.Capabilities) != 0 {
		t.Fatalf("nil capabilities advertised %#v, want empty set", nodeAgent.registration.Capabilities)
	}
}

func TestShortLeaseRenewalKeepsLongProcessAlive(t *testing.T) {
	network := plain.NewNetwork()
	serverFabric := network.NewFabric(fabric.Identity{NodeID: "control-plane"})
	store, err := l1.OpenStore(filepath.Join(t.TempDir(), "l1.sqlite"), l1.StoreOptions{LeaseDuration: 8 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	store.SetReadSnapshotHardLimitForTest(2 * time.Second)
	defer store.Close()
	server, err := l1.NewServer(serverFabric, store, l1.ServerConfig{NodePolicies: map[string]l1.NodePolicy{"stable-node": l1.DefaultNodePolicy("linux")}})
	if err != nil {
		t.Fatal(err)
	}
	listener, err := serverFabric.Listen("tcp", "wefty://control-plane")
	if err != nil {
		t.Fatal(err)
	}
	serverContext, stopServer := context.WithCancel(context.Background())
	served := make(chan error, 1)
	go func() { served <- server.Serve(serverContext, listener) }()
	defer func() {
		stopServer()
		if err := <-served; err != nil {
			t.Errorf("serve: %v", err)
		}
	}()

	agentFabric := network.NewFabric(fabric.Identity{NodeID: "fabric-node", Tags: []string{l1.DefaultAgentPrincipalTag}})
	nodeAgent, err := New(Config{
		HandoffRoot:         t.TempDir(),
		Fabric:              agentFabric,
		ControlPlaneAddress: "wefty://control-plane",
		NodeID:              "stable-node",
		BootSessionID:       "boot-renewal",
		Version:             "test",
		Capabilities:        map[string]bool{"kind:process": true},
		HeartbeatInterval:   5 * time.Second,
		ClaimInterval:       10 * time.Millisecond,
		RenewalInterval:     100 * time.Millisecond,
		LogSpoolDirectory:   t.TempDir(),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer nodeAgent.Close()
	agentContext, stopAgent := context.WithCancel(context.Background())
	agentDone := make(chan error, 1)
	go func() { agentDone <- nodeAgent.Run(agentContext) }()

	workingDirectory := t.TempDir()
	job, _, err := store.CreateJob(context.Background(), contract.JobSpec{
		SchemaVersion: contract.SchemaVersionV1,
		DispatchKey:   "short-lease",
		Kind:          "process",
		Class:         contract.JobClassOneShot,
		RoutingTags:   []string{"linux"},
		Execution: contract.ExecutionSpec{
			Executable:       contract.ExecutableSpec{Path: agentHelperPath},
			Argv:             []string{"processhelper", "sleep", "12000"},
			WorkingDirectory: workingDirectory,
			HandoffDirectory: workingDirectory,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	started := time.Now()
	completed := waitForJobState(t, store, job.JobID, contract.JobSucceeded, 25*time.Second)
	if elapsed := time.Since(started); elapsed < 11*time.Second {
		t.Fatalf("job completed in %s; helper did not outlive the initial lease", elapsed)
	}
	if completed.State != contract.JobSucceeded {
		t.Fatalf("job state = %q", completed.State)
	}
	stopAgent()
	if err := <-agentDone; err != nil {
		t.Fatalf("agent Run() = %v", err)
	}
}

func TestLeaseRenewalContinuesWhileCompletionRetriesPastOriginalExpiry(t *testing.T) {
	const leaseDuration = 6 * time.Second
	const renewalInterval = 200 * time.Millisecond
	const retryInterval = 50 * time.Millisecond
	clock := newManualClock(time.Now())
	initialTime := clock.Now()
	initialRenewal := initialTime.Add(renewalInterval)
	network := plain.NewNetwork()
	serverFabric := network.NewFabric(fabric.Identity{NodeID: "control-plane"})
	store, err := l1.OpenStore(filepath.Join(t.TempDir(), "completion-retry.sqlite"), l1.StoreOptions{Clock: clock, LeaseDuration: leaseDuration})
	if err != nil {
		t.Fatal(err)
	}
	store.SetReadSnapshotHardLimitForTest(2 * time.Second)
	defer store.Close()
	l1Server, err := l1.NewServer(serverFabric, store, l1.ServerConfig{NodePolicies: map[string]l1.NodePolicy{"stable-node": l1.DefaultNodePolicy("linux")}})
	if err != nil {
		t.Fatal(err)
	}

	// Queue before Agent.Run so no idle claim tick has to move the clock.
	directory := t.TempDir()
	truePath, err := exec.LookPath("true")
	if err != nil {
		t.Fatal(err)
	}
	job, _, err := store.CreateJob(t.Context(), contract.JobSpec{
		SchemaVersion: contract.SchemaVersionV1, DispatchKey: "completion-retry", Kind: "process", Class: contract.JobClassOneShot, RoutingTags: []string{"linux"},
		Execution: contract.ExecutionSpec{
			Executable: contract.ExecutableSpec{Path: truePath}, Argv: []string{"true"},
			WorkingDirectory: directory, HandoffDirectory: directory,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	var completionAvailable atomic.Bool
	var completionRequests atomic.Int32
	completionBlocked := make(chan struct{}, 1)
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.URL.Path, "/"+job.JobID+"/") && strings.HasSuffix(r.URL.Path, "/complete") && !completionAvailable.Load() {
			completionRequests.Add(1)
			select {
			case completionBlocked <- struct{}{}:
			default:
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadRequest)
			_ = json.NewEncoder(w).Encode(contract.ErrorResponse{Error: contract.APIError{
				Code: contract.ErrorInternal, Message: "completion temporarily unavailable", Retryable: false,
			}})
			return
		}
		l1Server.Handler().ServeHTTP(w, r)
	})
	listener, err := serverFabric.Listen("tcp", "wefty://control-plane")
	if err != nil {
		t.Fatal(err)
	}
	httpServer := &http.Server{Handler: handler}
	served := make(chan error, 1)
	go func() { served <- httpServer.Serve(listener) }()
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), testwait.Bound)
		defer cancel()
		if err := httpServer.Shutdown(ctx); err != nil {
			t.Errorf("join completion retry L1 handlers: %v", err)
			_ = httpServer.Close()
		}
		if err := <-served; err != nil && !errors.Is(err, http.ErrServerClosed) {
			t.Errorf("serve completion retry L1: %v", err)
		}
	}()

	agentFabric := network.NewFabric(fabric.Identity{NodeID: "fabric-node", Tags: []string{l1.DefaultAgentPrincipalTag}})
	nodeAgent, err := New(Config{
		HandoffRoot: t.TempDir(),
		Fabric:      agentFabric, ControlPlaneAddress: "wefty://control-plane",
		NodeID: "stable-node", BootSessionID: "boot-completion-retry", Version: "test", Clock: clock,
		Capabilities:      map[string]bool{"kind:process": true},
		HeartbeatInterval: time.Second, ClaimInterval: 5 * time.Millisecond,
		RenewalInterval: renewalInterval, LogRetryInterval: retryInterval,
		LogSpoolDirectory: t.TempDir(),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer nodeAgent.Close()
	ctx, cancel := context.WithCancel(t.Context())
	agentDone := make(chan error, 1)
	go func() { agentDone <- nodeAgent.Run(ctx) }()
	defer func() {
		completionAvailable.Store(true)
		cancel()
		if err := <-agentDone; err != nil {
			t.Errorf("agent Run() = %v", err)
		}
	}()

	testwait.Receive(t, "blocked completion", completionBlocked)
	attempt := func() l1.Attempt {
		attempts, err := store.ListJobAttempts(t.Context(), job.JobID)
		if err != nil || len(attempts) != 1 {
			t.Fatalf("expected one attempt: %+v %v", attempts, err)
		}
		return attempts[0]
	}
	original := attempt()
	if !original.LeaseLive || !original.LeaseExpiresAt.Equal(initialTime.Add(leaseDuration)) {
		t.Fatalf("initial lease = %+v", original)
	}
	// Pin the first renewal before driving the completion retry. A rejected
	// request alone does not establish that the completion loop has retried.
	if err := awaitFixtureCondition(ctx, "renewal wait", func() bool {
		return clock.renewalWaitArmed(initialRenewal)
	}); err != nil {
		t.Fatal(err)
	}
	if err := awaitFixtureCondition(ctx, "completion retry before first renewal", func() bool {
		if !clock.renewalWaitArmed(initialRenewal) {
			t.Fatal("initial renewal wait stopped before completion retried")
		}
		if completionRequests.Load() >= 2 {
			return true
		}
		// Drive only the first completion retry timer, once. While waiting
		// for its HTTP request, keep the clock below the renewal deadline.
		if clock.Now().Equal(initialTime) {
			clock.advance(retryInterval, func(timer *manualTimer) bool { return timer.completionWait })
		}
		return false
	}); err != nil {
		t.Fatal(err)
	}
	retriedAt := clock.Now()
	if !retriedAt.Equal(initialTime.Add(retryInterval)) || !retriedAt.Before(initialRenewal) || !clock.renewalWaitArmed(initialRenewal) {
		t.Fatalf("completion retried without preserving initial renewal wait: retry=%s renewal=%s", retriedAt, initialRenewal)
	}
	beforeRenewal := attempt()
	if beforeRenewal.AttemptID != original.AttemptID || !beforeRenewal.LeaseLive || !beforeRenewal.LeaseExpiresAt.Equal(original.LeaseExpiresAt) {
		t.Fatalf("original lease changed before triggering renewal: original=%+v current=%+v", original, beforeRenewal)
	}
	// Only now trigger renewal. Keep a meaningful margin in the renewed
	// lease for the later expiry check.
	clock.Advance(initialTime.Add(2 * time.Second).Sub(clock.Now()))
	if err := awaitFixtureCondition(ctx, "committed completion-phase renewal", func() bool {
		if !clock.Now().Before(original.LeaseExpiresAt) {
			t.Fatal("renewal did not succeed before original lease expiry")
		}
		// After the clock jump consumed the first wait, the next regular
		// wait marks a successful response and local watchdog renewal.
		if clock.renewalWaitArmed(clock.Now().Add(renewalInterval)) {
			return true
		}
		// A canceled RPC can arm a transient retry. Drive that wait without
		// advancing time while the real HTTP/SQLite operation is in flight.
		if clock.Now().Add(retryInterval).Before(original.LeaseExpiresAt) {
			clock.advance(retryInterval, func(timer *manualTimer) bool { return timer.renewalWait })
		}
		return false
	}); err != nil {
		t.Fatal(err)
	}
	// Read the real committed L1 row, including its identity and deadline.
	committed := attempt()
	// L1 writes the renewal transaction's time plus leaseDuration as expiry.
	renewedAt := committed.LeaseExpiresAt.Add(-leaseDuration)
	if committed.AttemptID != original.AttemptID || !committed.LeaseLive || !committed.LeaseExpiresAt.After(original.LeaseExpiresAt) ||
		!renewedAt.After(retriedAt) || !renewedAt.Before(original.LeaseExpiresAt) || !clock.Now().Before(original.LeaseExpiresAt) {
		t.Fatalf("renewal was not committed after retry and before original expiry: retry=%s renewed=%s original=%+v committed=%+v", retriedAt, renewedAt, original, committed)
	}
	pastOriginal := original.LeaseExpiresAt.Add(time.Millisecond)
	if !clock.Now().Before(pastOriginal) || !pastOriginal.Before(committed.LeaseExpiresAt) {
		t.Fatalf("cannot cross original expiry within renewed lease: now=%s target=%s expiry=%s", clock.Now(), pastOriginal, committed.LeaseExpiresAt)
	}
	clock.Advance(pastOriginal.Sub(clock.Now()))
	if _, err := store.Reconcile(t.Context()); err != nil {
		t.Fatal(err)
	}
	stillActive, err := store.GetJob(t.Context(), job.JobID)
	live := attempt()
	if err != nil || stillActive.State != contract.JobRunning || stillActive.CurrentAttemptID != original.AttemptID ||
		live.AttemptID != original.AttemptID || live.State != contract.AttemptRunning || !live.LeaseLive || live.Result != nil ||
		live.LeaseExpiresAt.Before(committed.LeaseExpiresAt) {
		t.Fatalf("attempt did not survive original expiry while completion was unavailable: job=%+v attempt=%+v error=%v", stillActive, live, err)
	}

	completionAvailable.Store(true)
	if err := awaitFixtureCondition(ctx, "completion after release", func() bool {
		completed, err := store.GetJob(t.Context(), job.JobID)
		if err != nil {
			t.Fatal(err)
		}
		if completed.State == contract.JobSucceeded {
			return true
		}
		if completed.State == contract.JobFailed {
			t.Fatalf("job failed after completion became available: current_attempt=%s blocked_completions=%d", completed.CurrentAttemptID, completionRequests.Load())
		}
		clock.advance(retryInterval, func(timer *manualTimer) bool { return timer.completionWait })
		return false
	}); err != nil {
		t.Fatal(err)
	}
	completed, err := store.GetJob(t.Context(), job.JobID)
	if err != nil || completed.State != contract.JobSucceeded {
		t.Fatalf("completion retry result = state %q error %v", completed.State, err)
	}
	settled := attempt()
	if settled.AttemptID != original.AttemptID || settled.State != contract.AttemptSucceeded || settled.Result == nil || settled.Result.ExitCode == nil || *settled.Result.ExitCode != 0 {
		t.Fatalf("original attempt did not complete successfully: %+v", settled)
	}
}

// Exercise Agent.Run, its real session claim loop and the real L1 store; a
// class gate alone cannot show that a later job survives the routed error.
func TestAgentContinuesAfterDirectiveDuringCompletion(t *testing.T) {
	for _, directive := range []l1.AttemptDirective{l1.AttemptDirectiveStop, l1.AttemptDirectiveRestart} {
		t.Run(string(directive), func(t *testing.T) {
			started := time.Now()
			clock := newManualClock(time.Now())
			ctx, cancel := context.WithTimeout(t.Context(), hostedFixtureTimeout)
			defer cancel()
			network := plain.NewNetwork()
			serverFabric := network.NewFabric(fabric.Identity{NodeID: "control-plane"})
			store, err := l1.OpenStore(filepath.Join(t.TempDir(), "directive.sqlite"), l1.StoreOptions{Clock: clock, LeaseDuration: time.Second})
			if err != nil {
				t.Fatal(err)
			}
			store.SetReadSnapshotHardLimitForTest(2 * time.Second)
			defer store.Close()
			l1Server, err := l1.NewServer(serverFabric, store, l1.ServerConfig{NodePolicies: map[string]l1.NodePolicy{"stable-node": l1.DefaultNodePolicy("linux")}})
			if err != nil {
				t.Fatal(err)
			}
			createJob := func(key string) l1.Job {
				directory := t.TempDir()
				job, _, createErr := store.CreateJob(t.Context(), contract.JobSpec{
					SchemaVersion: contract.SchemaVersionV1, DispatchKey: key, Kind: contract.JobKindProcess,
					Class: contract.JobClassOneShot, RoutingTags: []string{"linux"},
					Execution: contract.ExecutionSpec{
						Executable: contract.ExecutableSpec{Path: agentHelperPath}, Argv: []string{agentHelperPath},
						WorkingDirectory: directory, HandoffDirectory: directory,
					},
				})
				if createErr != nil {
					t.Fatal(createErr)
				}
				return job
			}
			first := createJob("directive-first")
			completionEntered := make(chan struct{})
			completionCanceled := make(chan struct{})
			secondCompleted := make(chan struct{}, 1)
			var firstRequest atomic.Bool
			var stopResponse atomic.Bool
			handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if strings.Contains(r.URL.Path, "/"+first.JobID+"/") && strings.HasSuffix(r.URL.Path, "/complete") && firstRequest.CompareAndSwap(false, true) {
					// Decode the entire body so the first request is definitely
					// delivery, not a connection setup or request-body failure.
					var completion l1.CompletionRequest
					if err := json.NewDecoder(r.Body).Decode(&completion); err != nil {
						t.Error(err)
						return
					}
					if completion.Result.RuntimeFailure == nil {
						t.Error("first completion lacks injected runtime failure")
					}
					close(completionEntered)
					select {
					case <-r.Context().Done():
					case <-ctx.Done():
						t.Error("controller deadline released first completion")
					}
					close(completionCanceled)
					return
				}
				if strings.Contains(r.URL.Path, "/"+first.JobID+"/") && strings.HasSuffix(r.URL.Path, "/lease") {
					select {
					case <-completionEntered:
					default:
						// Preserve early renewals and their original deadlines;
						// only completion-phase renewals carry the test directive.
						l1Server.Handler().ServeHTTP(w, r)
						return
					}
					response := httptest.NewRecorder()
					l1Server.Handler().ServeHTTP(response, r)
					if response.Code != http.StatusOK {
						w.WriteHeader(response.Code)
						_, _ = w.Write(response.Body.Bytes())
						return
					}
					var lease l1.AttemptLease
					if err := json.Unmarshal(response.Body.Bytes(), &lease); err != nil {
						t.Error(err)
						return
					}
					lease.Directive = directive
					stopResponse.Store(true)
					w.Header().Set("Content-Type", "application/json")
					_ = json.NewEncoder(w).Encode(lease)
					return
				}
				l1Server.Handler().ServeHTTP(w, r)
				if strings.HasSuffix(r.URL.Path, "/complete") && !strings.Contains(r.URL.Path, "/"+first.JobID+"/") {
					select {
					case secondCompleted <- struct{}{}:
					default:
					}
				}
			})
			listener, err := serverFabric.Listen("tcp", "wefty://control-plane")
			if err != nil {
				t.Fatal(err)
			}
			var handlerMu sync.Mutex
			var handlers sync.WaitGroup
			handlersOpen := true
			activePaths := map[string]int{}
			httpServer := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				handlerMu.Lock()
				if !handlersOpen {
					handlerMu.Unlock()
					return
				}
				handlers.Add(1)
				activePaths[r.URL.Path]++
				handlerMu.Unlock()
				defer func() {
					handlerMu.Lock()
					activePaths[r.URL.Path]--
					handlerMu.Unlock()
					handlers.Done()
				}()
				// Retain request cancellation and bind every handler to the
				// fixture lifetime, including idle claim requests at cleanup.
				requestCtx, cancelRequest := context.WithCancel(r.Context())
				stopCancellation := context.AfterFunc(ctx, cancelRequest)
				defer stopCancellation()
				defer cancelRequest()
				handler.ServeHTTP(w, r.WithContext(requestCtx))
			})}
			served := make(chan error, 1)
			go func() { served <- httpServer.Serve(listener) }()
			defer func() {
				// Fence handler admission before joining, so Wait cannot
				// race a new Add even while Close cancels live connections.
				handlerMu.Lock()
				handlersOpen = false
				handlerMu.Unlock()
				_ = httpServer.Close()
				joined := make(chan struct{})
				go func() { handlers.Wait(); close(joined) }()
				select {
				case <-joined:
				case <-time.After(testwait.Bound):
					handlerMu.Lock()
					t.Errorf("directive handlers did not join: %v", activePaths)
					handlerMu.Unlock()
				}
				if err := <-served; err != nil && !errors.Is(err, http.ErrServerClosed) {
					t.Errorf("serve directive test: %v", err)
				}
			}()
			var runs atomic.Int32
			nodeAgent, err := New(Config{
				HandoffRoot:         t.TempDir(),
				Fabric:              network.NewFabric(fabric.Identity{NodeID: "fabric-node", Tags: []string{l1.DefaultAgentPrincipalTag}}),
				ControlPlaneAddress: "wefty://control-plane", NodeID: "stable-node", BootSessionID: "boot-directive", Version: "test", Clock: clock,
				Capabilities: map[string]bool{"kind:process": true}, MaxOneshotSlots: 1,
				HeartbeatInterval: time.Second, ClaimInterval: time.Millisecond, RenewalInterval: 100 * time.Millisecond,
				OperationTimeout: hostedFixtureTimeout, LogRetryInterval: time.Millisecond, LogSpoolDirectory: t.TempDir(),
				WorkloadRuntimes: map[string]WorkloadRuntime{contract.JobKindProcess: testProcessRuntime(directiveContinuationRunner(func(_ context.Context, request processrunner.Request, _ processrunner.OutputSink) (contract.ProcessResult, error) {
					if request.Started != nil {
						request.Started()
					}
					if runs.Add(1) == 1 {
						return contract.ProcessResult{RuntimeFailure: &contract.RuntimeFailure{Code: contract.RuntimeFailureUnavailable, Message: "helper generation lost"}}, nil
					}
					zero := 0
					return contract.ProcessResult{ExitCode: &zero}, nil
				}))},
			})
			if err != nil {
				t.Fatal(err)
			}
			defer nodeAgent.Close()
			done := make(chan error, 1)
			go func() { done <- nodeAgent.Run(ctx) }()
			defer func() {
				cancel()
				if err := <-done; err != nil {
					t.Errorf("Agent.Run returned error: %v", err)
				}
			}()
			select {
			case <-completionEntered:
			case <-ctx.Done():
				t.Fatalf("phase=first completion elapsed=%s: %v", time.Since(started), ctx.Err())
			}
			second := createJob("directive-second")
			if err := awaitFixtureCondition(ctx, "completion-phase renewal timer", func() bool {
				return clock.hasDeadline(clock.Now().Add(100 * time.Millisecond))
			}); err != nil {
				t.Fatal(err)
			}
			clock.Advance(100 * time.Millisecond)
			select {
			case <-secondCompleted:
			case <-ctx.Done():
				t.Fatalf("phase=subsequent completion elapsed=%s: %v", time.Since(started), ctx.Err())
			}
			// A completion request can be refused transiently (including a
			// started-acknowledgement race). Its handler returning is not the
			// durable success fact. Keep asserting eventual success.
			got, err := waitForFailureJobState(store, second.JobID, contract.JobSucceeded, hostedFixtureTimeout)
			if err != nil || got.State != contract.JobSucceeded || runs.Load() != 2 || !stopResponse.Load() {
				t.Fatalf("subsequent job=%+v err=%v runs=%d directive=%v", got, err, runs.Load(), stopResponse.Load())
			}
			select {
			case <-completionCanceled:
			case <-ctx.Done():
				t.Fatal("first completion handler did not join")
			}
			firstState, err := store.GetJob(t.Context(), first.JobID)
			if err != nil {
				t.Fatal(err)
			}
			waitCompletionReceiptState(t, nodeAgent.outbox, firstState.CurrentAttemptID, "delivered", hostedFixtureTimeout)
			t.Logf("directive=%s first_completion=delivered second_job=%s state=%s runs=%d", directive, second.JobID, got.State, runs.Load())
		})
	}
}

type directiveContinuationRunner func(context.Context, processrunner.Request, processrunner.OutputSink) (contract.ProcessResult, error)

func (run directiveContinuationRunner) Run(ctx context.Context, request processrunner.Request, sink processrunner.OutputSink) (contract.ProcessResult, error) {
	return run(ctx, request, sink)
}

type panicRunner struct{}

func (panicRunner) Run(context.Context, processrunner.Request, processrunner.OutputSink) (contract.ProcessResult, error) {
	panic("unsupported kind reached process runner")
}

type emittingRunner struct{}

func (emittingRunner) Run(ctx context.Context, request processrunner.Request, sink processrunner.OutputSink) (contract.ProcessResult, error) {
	if request.Started != nil {
		request.Started()
	}
	if err := sink.WriteOutput(ctx, contract.LogEvent{
		AttemptID: request.AttemptID,
		Stream:    contract.LogStdout,
		Sequence:  0,
		Bytes:     []byte("before wrun_log_"),
	}); err != nil {
		return contract.ProcessResult{}, err
	}
	if err := sink.WriteOutput(ctx, contract.LogEvent{
		AttemptID: request.AttemptID,
		Stream:    contract.LogStdout,
		Sequence:  1,
		Bytes:     []byte("secret after"),
	}); err != nil {
		return contract.ProcessResult{}, err
	}
	exitCode := 0
	return contract.ProcessResult{ExitCode: &exitCode}, nil
}

type bufferedOutputRunner struct{}

func (bufferedOutputRunner) Run(ctx context.Context, request processrunner.Request, sink processrunner.OutputSink) (contract.ProcessResult, error) {
	if request.Started != nil {
		request.Started()
	}
	if err := sink.WriteOutput(ctx, contract.LogEvent{
		AttemptID: request.AttemptID, Stream: contract.LogStdout, Sequence: 0, Bytes: []byte("tail"),
	}); err != nil {
		return contract.ProcessResult{}, err
	}
	exitCode := 0
	return contract.ProcessResult{ExitCode: &exitCode}, nil
}

func waitForJobState(t *testing.T, store *l1.Store, jobID string, state contract.JobState, timeout time.Duration) l1.Job {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		job, err := store.GetJob(context.Background(), jobID)
		if err != nil {
			t.Fatal(err)
		}
		if job.State == state {
			return job
		}
		if job.State == contract.JobFailed {
			t.Fatalf("job failed while waiting for %q", state)
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for job %q state %q", jobID, state)
	return l1.Job{}
}

func newHTTPClient(participant fabric.Fabric, address string) *http.Client {
	return &http.Client{Transport: &http.Transport{DialContext: func(ctx context.Context, network, _ string) (net.Conn, error) {
		return participant.Dial(ctx, network, address)
	}}}
}

func TestAgentRegistrationUsesFabricConnectHost(t *testing.T) {
	assertAgentRegistrationUsesFabricConnectHost(t)
}

func assertAgentRegistrationUsesFabricConnectHost(t *testing.T) {
	t.Helper()
	network := plain.NewNetwork()
	participant := network.NewFabric(fabric.Identity{NodeID: "node-connect-host"})
	managedRoot, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	nodeAgent, err := New(Config{
		HandoffRoot: t.TempDir(),
		Fabric:      participant, ControlPlaneAddress: "wefty://control-plane",
		NodeID: "node-connect-host", BootSessionID: "boot-connect-host", Version: "test",
		LogSpoolDirectory: t.TempDir(), ManagedRootDirectory: managedRoot,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(nodeAgent.Close)
	if got := nodeAgent.registration.ConnectHost; got != participant.ConnectHost() || got != "127.0.0.1" {
		t.Fatalf("registration connect_host = %q, Fabric projected %q", got, participant.ConnectHost())
	}
}
