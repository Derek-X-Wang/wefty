package execsweep

import (
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func TestFirstInventoryDeadline(t *testing.T) {
	if runtime.GOOS != "darwin" && runtime.GOOS != "linux" {
		t.Skip("process inventory requires Darwin or Linux")
	}
	for _, tc := range []struct{ name, setup, deadline, want string }{
		{"node", "exec_scan_deadline=3", "3", "complete"},
		{"cli_default", "", "1", "skipped"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			deadlineLog := filepath.Join(t.TempDir(), "deadline")
			// Model an inventory that completes within three seconds but exceeds
			// the CLI's one-second budget. Record the actual deadline passed by
			// the sweep. TestBoundedInventoryLeavesNoProcesses exercises the
			// real timer, scanner cancellation and cleanup.
			command := exec.CommandContext(t.Context(), "/bin/bash", "-c", Script+`
deadline_log=$2
exec_storage_bounded_inventory() {
  printf '%s\n' "${3-}" >> "$deadline_log" || return 2
  case "${3-}" in
    3) return 0 ;;
    1) return 137 ;;
    *) return 2 ;;
  esac
}
unset exec_scan_deadline
`+tc.setup+`
sweep_exec_storage_processes "$1"
printf '%s\n' "$exec_sweep_outcome"
`, "scan-deadline", t.TempDir(), deadlineLog)
			var stderr strings.Builder
			command.Stderr = &stderr
			out, err := command.Output()
			if err != nil || strings.TrimSpace(string(out)) != tc.want {
				t.Fatalf("outcome=%q want=%s: %v; %s", out, tc.want, err, &stderr)
			}
			deadline, err := os.ReadFile(deadlineLog)
			if err != nil || string(deadline) != tc.deadline+"\n" {
				t.Fatalf("first inventory deadline=%q, want %q: %v", deadline, tc.deadline+"\n", err)
			}
			wantWarning := ""
			if tc.want == "skipped" {
				wantWarning = "wefty: warning: could not scan processes in run storage\n"
			}
			if stderr.String() != wantWarning {
				t.Fatalf("diagnostics=%q, want %q", &stderr, wantWarning)
			}
		})
	}
}
