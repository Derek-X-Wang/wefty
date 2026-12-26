//go:build darwin || linux

package serviceacceptance

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"
)

const realTimingEvidenceEnvironment = "WEFTY_REALTIME_EVIDENCE_DIR"

// Share the acknowledgement and evidence path with ordinary unit tests; only
// the real-time caller supplies the FIFO submission.
func requestLinuxRootFaultWithSubmit(ctx context.Context, directory, action string, submit func() ([]byte, error)) error {
	done := filepath.Join(directory, action+".done")
	failure := filepath.Join(directory, action+".failed")
	_ = os.Remove(done)
	_ = os.Remove(failure)
	if output, err := submit(); err != nil {
		recordLinuxRootFaultFailurePhase(action, "submission_unconfirmed")
		return fmt.Errorf("trigger fault %s: %w\n%s", action, err, output)
	}
	for ctx.Err() == nil {
		if _, err := os.Stat(done); err == nil {
			return nil
		}
		if payload, err := os.ReadFile(failure); err == nil {
			recordLinuxRootFaultFailurePhase(action, "root_assertion_failed")
			return fmt.Errorf("root assertion %s failed: %s", action, payload)
		}
		time.Sleep(100 * time.Millisecond)
	}
	recordLinuxRootFaultFailurePhase(action, "acknowledgement_unconfirmed")
	return fmt.Errorf("fault %s did not complete", action)
}

// Preserve the already-classified failure phase in the existing unconditional
// CI diagnostics. Only the synthetic actions from #1732 are recorded. Evidence
// is best effort and does not affect the original fault result.
func recordLinuxRootFaultFailurePhase(action, phase string) {
	switch action {
	case "kill-helper:service-restart-survival", "stop-helper-topology", "start-helper-topology":
	default:
		return
	}
	directory := os.Getenv(realTimingEvidenceEnvironment)
	if directory == "" {
		return
	}
	file, err := os.OpenFile(filepath.Join(directory, "linux-oci-diagnostics.status.txt"), os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0o600)
	if err != nil {
		return
	}
	_, _ = fmt.Fprintf(file, "root_fault_failure action=%s phase=%s\n", action, phase)
	_ = file.Close()
}

func TestLinuxRootFaultFailurePhaseEvidence(t *testing.T) {
	faultDir := t.TempDir()
	evidenceDir := t.TempDir()
	t.Setenv(realTimingEvidenceEnvironment, evidenceDir)
	statusPath := filepath.Join(evidenceDir, "linux-oci-diagnostics.status.txt")

	submissionErr := errors.New("synthetic submission error")
	rejectSubmission := func() ([]byte, error) { return []byte("synthetic command output"), submissionErr }
	err := requestLinuxRootFaultWithSubmit(t.Context(), faultDir, "kill-helper:service-restart-survival", rejectSubmission)
	if !errors.Is(err, submissionErr) || err.Error() != "trigger fault kill-helper:service-restart-survival: synthetic submission error\nsynthetic command output" {
		t.Fatalf("submission failure changed: %v", err)
	}

	err = requestLinuxRootFaultWithSubmit(t.Context(), faultDir, "stop-helper-topology", func() ([]byte, error) {
		if err := os.WriteFile(filepath.Join(faultDir, "stop-helper-topology.failed"), []byte("synthetic supervisor rejection"), 0o600); err != nil {
			t.Fatal(err)
		}
		return nil, nil
	})
	if err == nil || err.Error() != "root assertion stop-helper-topology failed: synthetic supervisor rejection" {
		t.Fatalf("supervisor rejection changed: %v", err)
	}

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	err = requestLinuxRootFaultWithSubmit(ctx, faultDir, "start-helper-topology", func() ([]byte, error) {
		cancel()
		return nil, nil
	})
	if err == nil || err.Error() != "fault start-helper-topology did not complete" {
		t.Fatalf("missing acknowledgement changed: %v", err)
	}

	err = requestLinuxRootFaultWithSubmit(t.Context(), faultDir, "unlisted:synthetic", rejectSubmission)
	if !errors.Is(err, submissionErr) || err.Error() != "trigger fault unlisted:synthetic: synthetic submission error\nsynthetic command output" {
		t.Fatalf("unlisted submission failure changed: %v", err)
	}
	err = requestLinuxRootFaultWithSubmit(t.Context(), faultDir, "start-helper-topology", func() ([]byte, error) {
		return nil, os.WriteFile(filepath.Join(faultDir, "start-helper-topology.done"), nil, 0o600)
	})
	if err != nil {
		t.Fatalf("successful acknowledgement changed: %v", err)
	}

	want := "root_fault_failure action=kill-helper:service-restart-survival phase=submission_unconfirmed\n" +
		"root_fault_failure action=stop-helper-topology phase=root_assertion_failed\n" +
		"root_fault_failure action=start-helper-topology phase=acknowledgement_unconfirmed\n"
	got, err := os.ReadFile(statusPath)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != want {
		t.Fatalf("diagnostic status = %q, want %q", got, want)
	}
}
