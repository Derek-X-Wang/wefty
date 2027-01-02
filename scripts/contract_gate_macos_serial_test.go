package scripts

import (
	"encoding/json"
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
		"pull_request":  map[string]any{"branches": []any{"main"}},
		"push":          map[string]any{"branches": []any{"main"}},
		"schedule":      []any{map[string]any{"cron": "17 9 * * *"}},
		"workflow_call": nil,
	}
	if !maps.Equal(contract.Permissions, map[string]string{"contents": "read"}) || !reflect.DeepEqual(contract.On, wantOn) {
		t.Fatal("contract gate must keep its PR/main/nightly/called triggers and read-only permissions")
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
	// A leftover process ends the job with no segment results, as in job
	// 160727963739. The required check must stay red with every other lane green.
	leftover := exec.Command("bash", "-e", "-c", outer.Steps[0].Run)
	for key := range outer.Steps[0].Env {
		value := "success"
		switch key {
		case "MACOS_CONTRACT_RESULT":
			value = "failure"
		case "MACOS_RUNNER_RESULT", "MACOS_ACCEPTANCE_CMD_RESULT", "MACOS_ACCEPTANCE_REST_RESULT":
			value = ""
		}
		leftover.Env = append(leftover.Env, key+"="+value)
	}
	if out, err := leftover.CombinedOutput(); err == nil {
		t.Fatalf("leftover process left the required check green: %s", out)
	}
}

// macOSProcessDriver runs the real classifier against synthetic kernel facts.
// Each fact is a list of successive reads; the last one repeats.
const macOSProcessDriver = `import importlib.util, json, os, sys
spec = importlib.util.spec_from_file_location("processes", sys.argv[-1])
processes = importlib.util.module_from_spec(spec)
spec.loader.exec_module(processes)
with open(os.path.join(os.environ["FIXTURE_ROOT"], "kernel.json")) as source:
    facts = json.load(source)

class Kernel:
    def read(self, pid, key):
        if pid in (os.getpid(), os.getppid()):
            return facts["segment"]
        values = facts["processes"].get(str(pid), {}).get(key) or [None]
        return values.pop(0) if len(values) > 1 else values[0]
    def birth(self, pid):
        value = self.read(pid, "birth")
        return None if value is None else (value, 0)
    def coalition(self, pid):
        return self.read(pid, "coalition")
    def path(self, pid):
        return self.read(pid, "path")
    def file(self, path):
        info = {"resolved": path, "mode": 0o100755, "owner": 0, "flags": 0x80000}
        info.update((facts["files"] or {}).get(path, {}))
        return info["resolved"], info["mode"], info["owner"], info["flags"]

processes.main(Kernel(), sys.stdin, sys.stdout, sys.stderr)
`

const (
	macOSProcessStart = "Sat Dec 26 00:00:00 2026"
	macOSProcessBirth = 1798243200 // macOSProcessStart in UTC
	macOSSegment      = 7
	macOSOther        = 9
)

type macOSProcess struct {
	Birth     []int    `json:"birth"`
	Coalition []int    `json:"coalition"`
	Path      []string `json:"path"`
}

func macOSProcessAt(coalition int, path string) macOSProcess {
	return macOSProcess{Birth: []int{macOSProcessBirth}, Coalition: []int{coalition}, Path: []string{path}}
}

func writeMacOSProcessFixture(t *testing.T, root string, segment any, processes map[string]macOSProcess, files map[string]any) (python, driver string) {
	t.Helper()
	python, err := exec.LookPath("python3")
	if err != nil {
		t.Fatalf("the macOS process rule needs python3: %v", err)
	}
	payload, err := json.Marshal(map[string]any{"segment": segment, "processes": processes, "files": files})
	if err != nil {
		t.Fatal(err)
	}
	driver = filepath.Join(root, "driver.py")
	for path, data := range map[string][]byte{driver: []byte(macOSProcessDriver), filepath.Join(root, "kernel.json"): payload} {
		if err := os.WriteFile(path, data, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return python, driver
}

func TestContractGateMacOSProcessRule(t *testing.T) {
	const (
		service   = "/System/Library/PrivateFrameworks/MapsSync.framework/mapssyncd"
		simulator = "/Library/Developer/PrivateFrameworks/CoreSimulator.framework/Versions/A/XPCServices/SimulatorTrampoline.xpc/Contents/MacOS/SimulatorTrampoline"
	)
	// Written out again so that a changed or widened entry fails here.
	extensions := []string{
		"/System/Applications/Calendar.app/Contents/Extensions/CalendarIntentsExtension.appex/Contents/MacOS/CalendarIntentsExtension",
		"/System/Applications/Messages.app/Contents/Extensions/MessagesActionExtension.appex/Contents/MacOS/MessagesActionExtension",
		"/System/Applications/TV.app/Contents/PlugIns/TVCacheExtension.appex/Contents/MacOS/TVCacheExtension",
		"/System/Applications/Music.app/Contents/PlugIns/MusicCacheExtension.appex/Contents/MacOS/MusicCacheExtension",
		"/System/Applications/Mail.app/Contents/PlugIns/MailCacheDelete.appex/Contents/MacOS/MailCacheDelete",
	}
	apple := macOSProcessAt(macOSOther, service)
	reused, restarted, moved, unreadable, unnamed := apple, apple, apple, apple, apple
	reused.Birth = []int{macOSProcessBirth + 1}
	restarted.Birth = []int{macOSProcessBirth, macOSProcessBirth + 1}
	moved.Coalition = []int{macOSOther, macOSSegment}
	unreadable.Coalition = nil
	unnamed.Path = nil
	type ruleCase struct {
		name    string
		process macOSProcess
		file    map[string]any
		want    string // empty when the process is proven harmless
	}
	cases := []ruleCase{
		{name: "launchd service", process: apple},
		{name: "libexec service", process: macOSProcessAt(macOSOther, "/usr/libexec/tipsd")},
		{name: "launchd ssh-agent", process: macOSProcessAt(macOSOther, "/usr/bin/ssh-agent")},
		{name: "simulator service", process: macOSProcessAt(macOSOther, simulator), file: map[string]any{"flags": 0}},
		// Session, parent and command name do not matter: a detached helper
		// that outlived its parent still belongs to the segment.
		{name: "service binary from a test", process: macOSProcessAt(macOSSegment, service), want: "segment-owned"},
		{name: "ssh-agent from a test", process: macOSProcessAt(macOSSegment, "/usr/bin/ssh-agent"), want: "segment-owned"},
		{name: "detached helper", process: macOSProcessAt(macOSSegment, "/private/tmp/wefty-ci.x/tmp/helper"), want: "segment-owned"},
		{name: "wefty job under launchd", process: macOSProcessAt(macOSOther, "/private/tmp/wefty-ci.x/wefty-agent"), want: "not-apple-service"},
		{name: "Apple-like name", process: macOSProcessAt(macOSOther, "/private/tmp/com.apple.mapssyncd"), want: "not-apple-service"},
		{name: "general tool", process: macOSProcessAt(macOSOther, "/bin/sleep"), want: "not-apple-service"},
		{name: "other usr/bin tool", process: macOSProcessAt(macOSOther, "/usr/bin/ssh"), want: "not-apple-service"},
		{name: "path prefix lookalike", process: macOSProcessAt(macOSOther, "/usr/libexec-wefty/tipsd"), want: "not-apple-service"},
		{name: "other simulator file", process: macOSProcessAt(macOSOther, simulator+"-helper"), want: "not-apple-service"},
		{name: "symlink", process: apple, file: map[string]any{"resolved": "/private/tmp/helper"}, want: "not-apple-service"},
		{name: "not root-owned", process: apple, file: map[string]any{"owner": 501}, want: "not-apple-service"},
		{name: "writable", process: apple, file: map[string]any{"mode": 0o100775}, want: "not-apple-service"},
		{name: "unprotected system file", process: apple, file: map[string]any{"flags": 0}, want: "not-apple-service"},
		{name: "PID reused before the check", process: reused, want: "pid-reused"},
		{name: "PID reused during the check", process: restarted, want: "changed"},
		{name: "coalition changed", process: moved, want: "changed"},
		{name: "unreadable coalition", process: unreadable, want: "unreadable"},
		{name: "unreadable path", process: unnamed, want: "unreadable"},
		{name: "already gone", process: macOSProcess{}, want: "unreadable"},
		{name: "unlisted file in a listed bundle", process: macOSProcessAt(macOSOther, extensions[0]+"-helper"), want: "not-apple-service"},
		{name: "unlisted system app", process: macOSProcessAt(macOSOther, "/System/Applications/Mail.app/Contents/MacOS/Mail"), want: "not-apple-service"},
		{name: "copy of a listed bundle", process: macOSProcessAt(macOSOther, "/private/tmp/wefty-ci.x"+extensions[0]), want: "not-apple-service"},
	}
	for _, path := range extensions {
		listed, name := macOSProcessAt(macOSOther, path), filepath.Base(path)
		cases = append(cases,
			ruleCase{name: name, process: listed},
			ruleCase{name: name + " from a test", process: macOSProcessAt(macOSSegment, path), want: "segment-owned"},
			ruleCase{name: name + " unprotected", process: listed, file: map[string]any{"flags": 0}, want: "not-apple-service"},
			ruleCase{name: name + " not root-owned", process: listed, file: map[string]any{"owner": 501}, want: "not-apple-service"},
			ruleCase{name: name + " writable", process: listed, file: map[string]any{"mode": 0o100775}, want: "not-apple-service"},
			ruleCase{name: name + " resolves elsewhere", process: listed, file: map[string]any{"resolved": "/private/tmp/helper"}, want: "not-apple-service"},
		)
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			root := t.TempDir()
			files := map[string]any{}
			if test.file != nil {
				files[test.process.Path[0]] = test.file
			}
			python, driver := writeMacOSProcessFixture(t, root, macOSSegment, map[string]macOSProcess{"200": test.process}, files)
			// The reported command is untrusted; only kernel facts may decide.
			line := "200 " + macOSProcessStart + " /usr/libexec/claimed name"
			cmd := exec.Command(python, "-I", "-S", "-B", driver, "contract-gate-macos-processes.py")
			cmd.Env = append(os.Environ(), "FIXTURE_ROOT="+root, "TZ=UTC")
			cmd.Stdin = strings.NewReader(line + "\n")
			var stderr strings.Builder
			cmd.Stderr = &stderr
			out, err := cmd.Output()
			want := ""
			if test.want != "" {
				want = line + " [" + test.want + "]\n"
			}
			if err != nil || string(out) != want {
				t.Fatalf("got %q, want %q: %v\n%s", out, want, err, stderr.String())
			}
		})
	}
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
	// 200 is a helper the test left behind; 300 is a service launchd started.
	python, driver := writeMacOSProcessFixture(t, root, macOSSegment, map[string]macOSProcess{
		"200": macOSProcessAt(macOSSegment, "/usr/libexec/tipsd"),
		"300": macOSProcessAt(macOSOther, "/usr/libexec/tipsd"),
	}, nil)
	for name, stub := range map[string]string{
		"python3": `test "$CLASSIFIER_FAILS" = false || exit 1
exec "$REAL_PYTHON" -I -S -B "$DRIVER" "$@"`,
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
if [ -e "$FIXTURE_ROOT/leak" ]; then printf '200 %s leaked-helper\n' "$PROCESS_START"; fi
if [ -e "$FIXTURE_ROOT/service" ]; then printf '300 %s /usr/libexec/tipsd\n' "$PROCESS_START"; fi`,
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
for process in $NEW_PROCESSES; do touch "$FIXTURE_ROOT/$process"; done
exit "$TEST_EXIT"
`
	classifierFails := false
	run := func(status int, setupFails bool, newProcesses string, wantStepSuccess bool, wantOutput string) {
		t.Helper()
		for _, name := range []string{"leak", "service"} {
			if err := os.Remove(filepath.Join(root, name)); err != nil && !os.IsNotExist(err) {
				t.Fatal(err)
			}
		}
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
			"SETUP_FAILS="+fmt.Sprint(setupFails), "NEW_PROCESSES="+newProcesses, "TEST_EXIT="+fmt.Sprint(status),
			"REAL_PYTHON="+python, "DRIVER="+driver, "CLASSIFIER_FAILS="+fmt.Sprint(classifierFails),
			"PROCESS_START="+macOSProcessStart, "TZ=UTC")
		out, err := cmd.CombinedOutput()
		if (err == nil) != wantStepSuccess {
			t.Fatalf("wrapper step error=%v output=%s", err, out)
		}
		data, err := os.ReadFile(output)
		if err != nil || string(data) != wantOutput {
			t.Fatalf("wrapper output=%q, want %q: %v\n%s", data, wantOutput, err, out)
		}
	}
	// An ordinary test failure is recorded and lets the next segment run, also
	// when macOS started a service of its own meanwhile.
	run(1, false, "service", true, "result=failure\n")
	run(0, false, "", true, "result=success\n")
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
	run(0, true, "", false, "")
	if after, err := os.ReadFile(observation); err != nil || string(after) != string(data) {
		t.Fatal("test command ran despite setup failure")
	}
	run(0, false, "service", true, "result=success\n")
	// A leftover helper fails the step and records no result, whatever the
	// tests returned and whatever else macOS started.
	run(0, false, "leak", false, "")
	run(0, false, "leak service", false, "")
	run(1, false, "leak", false, "")
	// Without a verdict every new process counts.
	classifierFails = true
	run(0, false, "service", false, "")
}
