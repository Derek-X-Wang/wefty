package scripts

import (
	"fmt"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

func TestContractGateMacOSSerialJob(t *testing.T) {
	contract, payload := readWorkflow(t, "../.github/workflows/contract-gate.yml")
	wantOn := map[string]any{
		"pull_request": map[string]any{"branches": []any{"main"}},
		"push":         map[string]any{"branches": []any{"main"}},
	}
	if !maps.Equal(contract.Permissions, map[string]string{"contents": "read"}) || !reflect.DeepEqual(contract.On, wantOn) {
		t.Fatal("contract gate must keep its PR/main triggers and read-only permissions")
	}
	var workflow struct {
		Jobs map[string]struct {
			Name            string            `yaml:"name"`
			RunsOn          string            `yaml:"runs-on"`
			If              string            `yaml:"if"`
			ContinueOnError any               `yaml:"continue-on-error"`
			TimeoutMinutes  int               `yaml:"timeout-minutes"`
			Needs           []string          `yaml:"needs"`
			Outputs         map[string]string `yaml:"outputs"`
			Strategy        any               `yaml:"strategy"`
			Steps           []struct {
				ID              string         `yaml:"id"`
				Name            string         `yaml:"name"`
				If              string         `yaml:"if"`
				Run             string         `yaml:"run"`
				Uses            string         `yaml:"uses"`
				With            map[string]any `yaml:"with"`
				Env             map[string]any `yaml:"env"`
				ContinueOnError any            `yaml:"continue-on-error"`
			} `yaml:"steps"`
		} `yaml:"jobs"`
	}
	if err := yaml.Unmarshal(payload, &workflow); err != nil {
		t.Fatal(err)
	}
	mac := workflow.Jobs["macos-contract"]
	if mac.Name != "macos-contract / macos-latest" || mac.RunsOn != "macos-latest" || mac.Strategy != nil || mac.If != "" ||
		mac.ContinueOnError != nil || len(mac.Needs) != 0 || mac.TimeoutMinutes != 120 {
		t.Fatal("the three macOS segments must occupy one bounded hosted job")
	}
	linux := workflow.Jobs["mac-linux-runner"]
	if linux.Name != "mac-linux-runner / ubuntu-latest" || linux.RunsOn != "ubuntu-latest" || linux.Strategy != nil || len(linux.Needs) != 0 ||
		len(linux.Steps) != 3 || linux.Steps[2].Run != "go test -timeout=45m ./..." || linux.Steps[2].If != "" {
		t.Fatal("the Linux runner suite must retain its original independent execution")
	}
	if len(workflow.Jobs["service-acceptance"].Needs) != 0 {
		t.Fatal("Linux service acceptance must remain independent of macOS")
	}
	if len(mac.Steps) != 9 {
		t.Fatalf("macOS got %d steps, want checkout/setup/test/upload/checkout/test/checkout/test/aggregate", len(mac.Steps))
	}
	for _, i := range []int{0, 4, 6} {
		if mac.Steps[i].Uses != "actions/checkout@v7" || mac.Steps[i].If != "" || len(mac.Steps[i].With) != 0 {
			t.Fatalf("macOS step %d must restore the original checkout before the segment", i)
		}
	}
	setup := mac.Steps[1]
	if setup.Uses != "actions/setup-go@v7" || setup.With["go-version-file"] != "go.mod" || setup.With["cache-dependency-path"] != "go.sum" {
		t.Fatal("macOS must share the original Go toolchain/cache setup")
	}
	for i, id := range map[int]string{2: "runner", 5: "acceptance-cmd", 7: "acceptance-rest"} {
		step := mac.Steps[i]
		if step.ID != id || step.If != "" || step.ContinueOnError != nil || !strings.Contains(step.Run, "bash scripts/contract-gate-macos-segment.sh ") {
			t.Fatalf("macOS step %d must run %s through the isolation wrapper", i, id)
		}
	}
	for _, step := range mac.Steps {
		if step.ContinueOnError != nil {
			t.Fatalf("macOS step %q masks setup or isolation failures", step.Name)
		}
	}
	for _, text := range []string{`go test -json -timeout=45m ./... | tee "$report" | jq`, `status=("${PIPESTATUS[@]}")`,
		`[ "${status[1]}" -eq 0 ] && [ "${status[2]}" -eq 0 ] || exit 1`, `exit "${status[0]}"`, `report="$RUNNER_TEMP/go-test.json"`,
		`$RUNNER_TEMP/unfinished.json`, `$RUNNER_TEMP/failed-packages.json`} {
		if !strings.Contains(mac.Steps[2].Run, text) {
			t.Fatalf("macOS runner report lost %q", text)
		}
	}
	artifact := mac.Steps[3]
	if artifact.If != "always()" || artifact.Uses != "actions/upload-artifact@cf430e030ddbb5b0abf93d22962f4752f3646cd9" ||
		artifact.With["name"] != "go-test-json-macos-latest" || artifact.With["path"] != "${{ runner.temp }}/go-test.json" ||
		fmt.Sprint(artifact.With["retention-days"]) != "14" || artifact.With["if-no-files-found"] != "warn" {
		t.Fatal("macOS per-test JSON artifact contract changed")
	}
	if !maps.Equal(mac.Outputs, map[string]string{
		"runner":          "${{ steps.runner.outputs.result }}",
		"acceptance-cmd":  "${{ steps['acceptance-cmd'].outputs.result }}",
		"acceptance-rest": "${{ steps['acceptance-rest'].outputs.result }}",
	}) {
		t.Fatal("macOS job must expose each explicit result")
	}
	inner, outer := mac.Steps[8], workflow.Jobs["all-tests-pass"]
	if inner.If != "always()" || outer.Name != "all-tests-pass" || outer.If != "${{ always() }}" || outer.ContinueOnError != nil ||
		!slices.Equal(outer.Needs, []string{"acceptance-image", "unit", "debian-systemd-252", "sqlite-integration", "mac-linux-runner", "macos-contract", "service-acceptance", "dogfood-workflow", "branch-gates-workflow"}) || len(outer.Steps) != 1 {
		t.Fatal("the required merge check must depend on all existing lanes and the serial macOS job")
	}
	if outer.Steps[0].If != "" || outer.Steps[0].ContinueOnError != nil {
		t.Fatal("the required merge check must execute and propagate aggregate failure")
	}
	requireResults := func(script string, env map[string]any, expected map[string]string) {
		t.Helper()
		for key, value := range expected {
			if env[key] != value {
				t.Fatalf("result %s = %v, want %s", key, env[key], value)
			}
		}
		values := make(map[string]string, len(env))
		for key := range env {
			values[key] = "success"
		}
		run := func(values map[string]string, wantSuccess bool) {
			t.Helper()
			command := exec.Command("bash", "-e", "-c", script)
			command.Env = []string{}
			for key, value := range values {
				command.Env = append(command.Env, key+"="+value)
			}
			out, err := command.CombinedOutput()
			if (err == nil) != wantSuccess {
				t.Fatalf("result check env %v: error=%v output=%s", values, err, out)
			}
		}
		run(values, true)
		for key := range expected {
			bad := maps.Clone(values)
			delete(bad, key)
			run(bad, false)
			for _, result := range []string{"", "failure", "skipped", "cancelled", "neutral", "unexpected"} {
				bad[key] = result
				run(bad, false)
			}
		}
	}
	requireResults(inner.Run, inner.Env, map[string]string{
		"RUNNER_RESULT":          "${{ steps.runner.outputs.result }}",
		"ACCEPTANCE_CMD_RESULT":  "${{ steps['acceptance-cmd'].outputs.result }}",
		"ACCEPTANCE_REST_RESULT": "${{ steps['acceptance-rest'].outputs.result }}",
	})
	requireResults(outer.Steps[0].Run, outer.Steps[0].Env, map[string]string{
		"MACOS_CONTRACT_RESULT":        "${{ needs['macos-contract'].result }}",
		"MACOS_RUNNER_RESULT":          "${{ needs['macos-contract'].outputs.runner }}",
		"MACOS_ACCEPTANCE_CMD_RESULT":  "${{ needs['macos-contract'].outputs['acceptance-cmd'] }}",
		"MACOS_ACCEPTANCE_REST_RESULT": "${{ needs['macos-contract'].outputs['acceptance-rest'] }}",
	})
}

// Exercise the real wrapper with fake Go and process inventory, without any
// actual test, build, runner cleanup or host-process manipulation.
func TestContractGateMacOSSegmentIsolation(t *testing.T) {
	script, err := filepath.Abs("contract-gate-macos-segment.sh")
	if err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	bin := filepath.Join(root, "bin")
	if err := os.Mkdir(bin, 0o700); err != nil {
		t.Fatal(err)
	}
	for name, stub := range map[string]string{
		"git": `case "$*" in
  'rev-parse HEAD') echo candidate ;;
  'status --porcelain --untracked-files=all --ignored') ;;
  *) exit 1 ;;
esac`,
		"go": `case "$*" in
  'env GOCACHE'|'env GOMODCACHE'|'env GOPATH'|'env GOENV') echo "$FIXTURE_ROOT/$2" ;;
  'clean -testcache') test "$SETUP_FAILS" = false && echo expired >> "$FIXTURE_ROOT/cache-log" ;;
  *) exit 1 ;;
esac`,
		"ps": `printf '%s Mon Dec 26 00:00:00 2026 ps\n' "$$"
printf '100 Mon Dec 26 00:00:00 2026 runner\n'
if [ -e "$FIXTURE_ROOT/leak" ]; then printf '200 Mon Dec 26 00:00:00 2026 leaked-helper\n'; fi`,
		"sleep":  `exit 0`,
		"mktemp": `exec /usr/bin/mktemp -d "$FIXTURE_ROOT/segment.XXXXXX"`,
	} {
		if err := os.WriteFile(filepath.Join(bin, name), []byte("#!/bin/bash\n"+stub+"\n"), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	output := filepath.Join(root, "output")
	observation := filepath.Join(root, "observed")
	child := `set -eu
test "$HOME" != "$FIXTURE_ROOT" && test "$TMPDIR" != "$FIXTURE_ROOT"
test -d "$HOME" && test -d "$TMPDIR"
test ! -e "$HOME/stale" && test ! -e "$TMPDIR/stale"
test "$XDG_CONFIG_HOME" != "$FIXTURE_ROOT" && test -d "$XDG_CONFIG_HOME"
test "$GOTMPDIR" != "$FIXTURE_ROOT" && test -d "$GOTMPDIR"
test "$GOCACHE" = "$FIXTURE_ROOT/GOCACHE" && test "$GOMODCACHE" = "$FIXTURE_ROOT/GOMODCACHE"
test "$GOPATH" = "$FIXTURE_ROOT/GOPATH" && test "$GOENV" = "$FIXTURE_ROOT/GOENV"
test -s "$FIXTURE_ROOT/cache-log"
printf '%s\n' "$HOME" "$TMPDIR" >> "$FIXTURE_ROOT/observed"
touch "$HOME/stale" "$TMPDIR/stale"
if [ "$LEAK" = true ]; then touch "$FIXTURE_ROOT/leak"; fi
exit "$TEST_EXIT"
`
	run := func(status int, setupFails, leak, wantStepSuccess bool, wantOutput string) {
		t.Helper()
		if err := os.WriteFile(output, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		cmd := exec.Command("bash", script, "bash", "-e", "-c", child)
		cmd.Dir = root
		cmd.Env = append(os.Environ(), "PATH="+bin+":"+os.Getenv("PATH"), "HOME="+root, "TMPDIR="+root,
			"XDG_CONFIG_HOME="+root, "GOTMPDIR="+root,
			"WEFTY_EXEC_TEMP_ROOT=",
			"FIXTURE_ROOT="+root, "GITHUB_WORKSPACE="+root, "GITHUB_SHA=candidate", "GITHUB_OUTPUT="+output,
			"GITHUB_ACTIONS=true", "RUNNER_ENVIRONMENT=github-hosted", "RUNNER_OS=macOS",
			"SETUP_FAILS="+fmt.Sprint(setupFails), "LEAK="+fmt.Sprint(leak), "TEST_EXIT="+fmt.Sprint(status))
		out, err := cmd.CombinedOutput()
		if (err == nil) != wantStepSuccess {
			t.Fatalf("wrapper step error=%v output=%s", err, out)
		}
		data, err := os.ReadFile(output)
		if err != nil || string(data) != wantOutput {
			t.Fatalf("wrapper output=%q, want %q: %v\n%s", data, wantOutput, err, out)
		}
	}
	run(1, false, false, true, "result=failure\n")
	run(0, false, false, true, "result=success\n")
	data, err := os.ReadFile(observation)
	if err != nil {
		t.Fatal(err)
	}
	paths := strings.Split(strings.TrimSpace(string(data)), "\n")
	if len(paths) != 4 || paths[0] == paths[2] || paths[1] == paths[3] {
		t.Fatalf("each segment must obtain fresh home/temp roots: %q", paths)
	}
	for _, path := range paths {
		if _, err := os.Stat(path); !os.IsNotExist(err) {
			t.Fatalf("quiescent segment state survived at %s: %v", path, err)
		}
	}
	if log, err := os.ReadFile(filepath.Join(root, "cache-log")); err != nil || string(log) != "expired\nexpired\n" {
		t.Fatalf("each segment must expire cached Go test results: %q, %v", log, err)
	}
	run(0, true, false, false, "")
	if after, err := os.ReadFile(observation); err != nil || string(after) != string(data) {
		t.Fatal("test command ran despite setup failure")
	}
	run(0, false, true, false, "")
}
