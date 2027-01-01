package scripts

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/Derek-X-Wang/wefty/internal/computerconformance"
	"github.com/Derek-X-Wang/wefty/runner/lima"
	"github.com/Derek-X-Wang/wefty/runner/linuxunit"
	"github.com/Derek-X-Wang/wefty/runner/ocihelper"
	"github.com/Derek-X-Wang/wefty/runner/systemdpolicy"

	"gopkg.in/yaml.v3"
)

type workflowContract struct {
	Env         map[string]string      `yaml:"env"`
	On          map[string]any         `yaml:"on"`
	Permissions map[string]string      `yaml:"permissions"`
	Jobs        map[string]workflowJob `yaml:"jobs"`
}

type workflowJob struct {
	If             string            `yaml:"if"`
	Needs          any               `yaml:"needs"`
	Container      string            `yaml:"container"`
	Permissions    map[string]string `yaml:"permissions"`
	Uses           string            `yaml:"uses"`
	With           map[string]any    `yaml:"with"`
	TimeoutMinutes int               `yaml:"timeout-minutes"`
	Steps          []workflowStep    `yaml:"steps"`
}

type workflowStep struct {
	Name string         `yaml:"name"`
	If   string         `yaml:"if"`
	Uses string         `yaml:"uses"`
	Run  string         `yaml:"run"`
	With map[string]any `yaml:"with"`
	Env  map[string]any `yaml:"env"`
}

func TestAcceptanceImageWorkflowContract(t *testing.T) {
	image, imageBytes := readWorkflow(t, "../.github/workflows/acceptance-image.yml")
	build, buildBytes := readWorkflow(t, "../.github/workflows/acceptance-image-build.yml")
	gate, gateBytes := readWorkflow(t, "../.github/workflows/contract-gate.yml")
	realtiming, realtimingBytes := readWorkflow(t, "../.github/workflows/service-acceptance-realtiming.yml")
	scheduled, scheduledBytes := readWorkflow(t, "../.github/workflows/service-acceptance-realtiming-scheduled.yml")
	validateDebian252Lane := func(payload []byte) error {
		var candidate workflowContract
		if err := yaml.Unmarshal(payload, &candidate); err != nil {
			return err
		}
		debian252, ok := candidate.Jobs["debian-systemd-252"]
		if !ok || debian252.Container != "debian:12" {
			return errors.New("contract gate is missing its exact Debian 12 systemd 252 lane")
		}
		matches := 0
		for _, step := range debian252.Steps {
			if step.Name == "Verify the Debian 12 helper unit with systemd 252" && step.Env["WEFTY_REQUIRE_SYSTEMD_252"] == "1" &&
				strings.TrimSpace(step.Run) == "go test ./runner/linuxunit -run '^TestSystemd252LaneValidatesLegacyHelperPolicy$' -count=1" {
				matches++
			}
		}
		if matches != 1 {
			return fmt.Errorf("Debian 12 lane executes the exact systemd 252 guard %d times", matches)
		}
		return nil
	}
	if err := validateDebian252Lane(gateBytes); err != nil {
		t.Fatal(err)
	}
	mutatedLane := bytes.Replace(gateBytes, []byte("    container: debian:12\n"), []byte("    container: ubuntu:24.04\n    # decoy container: debian:12\n"), 1)
	if bytes.Equal(mutatedLane, gateBytes) || validateDebian252Lane(mutatedLane) == nil {
		t.Fatal("Debian 12 lane container drift mutation was accepted")
	}

	if _, ok := build.On["workflow_call"]; !ok {
		t.Fatal("acceptance-image must expose the secretless required workflow_call lane")
	}
	if _, ok := image.On["push"]; !ok {
		t.Fatal("acceptance-image must publish from push to main")
	}
	for _, workflow := range []workflowContract{image, build, gate, realtiming, scheduled} {
		if _, ok := workflow.On["pull_request_target"]; ok {
			t.Fatal("acceptance workflows must never use pull_request_target")
		}
	}
	if image.Permissions["packages"] != "" {
		t.Fatal("acceptance-image top-level permissions must not grant packages write")
	}
	publish := image.Jobs["publish"]
	if publish.Permissions["packages"] != "write" || !strings.Contains(publish.If, "github.event_name == 'push'") || !strings.Contains(publish.If, "refs/heads/main") {
		t.Fatalf("publisher permissions/guard = %+v if=%q", publish.Permissions, publish.If)
	}
	computerPublish := image.Jobs["publish-reference-computer"]
	if computerPublish.Permissions["packages"] != "write" || !strings.Contains(computerPublish.If, "github.event_name == 'push'") || !strings.Contains(computerPublish.If, "refs/heads/main") {
		t.Fatalf("Computer publisher permissions/guard = %+v if=%q", computerPublish.Permissions, computerPublish.If)
	}
	waylandPublish := image.Jobs["publish-wayland-reference-computer"]
	if waylandPublish.Permissions["packages"] != "write" || !strings.Contains(waylandPublish.If, "github.event_name == 'push'") || !strings.Contains(waylandPublish.If, "refs/heads/main") {
		t.Fatalf("Wayland Computer publisher permissions/guard = %+v if=%q", waylandPublish.Permissions, waylandPublish.If)
	}
	for name, job := range map[string]workflowJob{"publish": publish, "publish-reference-computer": computerPublish, "publish-wayland-reference-computer": waylandPublish} {
		text := marshalJob(t, job)
		for _, required := range []string{"crane\" push", "crane\" index append", ".oci.tar"} {
			if !strings.Contains(text, required) {
				t.Fatalf("%s does not promote executed OCI archives with %q", name, required)
			}
		}
		if strings.Contains(text, "docker buildx") || strings.Contains(text, "docker/build-push-action") {
			t.Fatalf("%s re-solves image bytes instead of promoting the executed archive", name)
		}
	}
	for name, job := range image.Jobs {
		if name != "publish" && name != "publish-reference-computer" && name != "publish-wayland-reference-computer" && job.Permissions["packages"] != "" {
			t.Fatalf("PR-callable job %s grants package permissions", name)
		}
	}
	for name, job := range build.Jobs {
		if job.Permissions["packages"] != "" {
			t.Fatalf("PR-callable job %s grants package permissions", name)
		}
	}
	pinnedAction := regexp.MustCompile(`^[^./][^@]*@[0-9a-f]{40}$`)
	for name, job := range image.Jobs {
		for _, step := range job.Steps {
			if step.Uses != "" && !pinnedAction.MatchString(step.Uses) {
				t.Fatalf("packages-write workflow job %s has mutable action ref %q", name, step.Uses)
			}
		}
	}
	for name, job := range build.Jobs {
		for _, step := range job.Steps {
			if step.Uses != "" && !pinnedAction.MatchString(step.Uses) {
				t.Fatalf("PR image workflow job %s has mutable action ref %q", name, step.Uses)
			}
		}
	}
	if strings.Contains(string(imageBytes), "secrets.") {
		t.Fatal("acceptance-image must not use repository secrets")
	}
	if strings.Contains(string(buildBytes), "secrets.") || strings.Contains(string(buildBytes), "github.token") {
		t.Fatal("PR-callable image build must not consume github.token")
	}
	for _, required := range []string{"Dry-run digest-only release manifest assembly", "scripts/build-oci-install-manifest.sh", "--probe-reference \"$IMAGE_NAME\"", "synthetic_digest=", ".probe_reference == $reference", ".probe_digest == $digest"} {
		if !strings.Contains(string(buildBytes), required) {
			t.Fatalf("PR-callable image build does not exercise release manifest assembly %q", required)
		}
	}
	for _, required := range []string{"reference-computer-platform-build", "examples/computer/Dockerfile", "examples/computer-wayland/Dockerfile", "scripts/test-computer-image-runtime.sh", "scripts/test-computer-wayland-furniture.sh", "scripts/measure-computer-image.sh", "wefty-computer-reference", "wefty-computer-wayland-reference", "usr/bin/wayvnc"} {
		if !strings.Contains(string(buildBytes), required) {
			t.Fatalf("PR-callable reference Computer build is missing %q", required)
		}
	}
	for name, workflow := range map[string]workflowContract{"required": build, "publisher": image} {
		referenceBuild := workflow.Jobs["reference-computer-platform-build"]
		text := marshalJob(t, referenceBuild)
		if strings.Count(text, "docker buildx build --no-cache") != 2 {
			t.Fatalf("%s reference Computer lane must perform exactly two empty-cache solves", name)
		}
		if strings.Contains(text, "if [[ $VARIANT == xfce") || strings.Contains(text, `crane" push --insecure "$layout" "$registry_reference"`) {
			t.Fatalf("%s reference Computer lane bypasses the second solve for one variant", name)
		}
		assertWaylandFurnitureInvocations(t, name, workflow)
		for _, required := range []string{"::error title=computer image runtime::stage", "stage='runtime-conformance'", "stage='digest-compare'", "stage='rootfs-export'", "stage='elf-validate'", "stage='receipt-finalize'"} {
			if !strings.Contains(text, required) {
				t.Fatalf("%s reference Computer runtime step is missing attributed stage %q", name, required)
			}
		}
	}

	called := gate.Jobs["acceptance-image"]
	if called.Uses != "./.github/workflows/acceptance-image-build.yml" {
		t.Fatalf("contract-gate image lane uses %q", called.Uses)
	}
	if !bytes.Contains(gateBytes, []byte("GOOS=linux go vet -tags=service_acceptance_realtiming ./...")) {
		t.Fatal("contract-gate does not compile the Linux production-timing acceptance surface")
	}
	if !bytes.Contains(gateBytes, []byte("GOOS=darwin go vet -tags=service_acceptance_realtiming ./...")) {
		t.Fatal("contract-gate does not compile the Darwin production-timing acceptance surface")
	}
	needs := stringSlice(t, gate.Jobs["all-tests-pass"].Needs)
	if !slices.Contains(needs, "acceptance-image") || !strings.Contains(string(gateBytes), "ACCEPTANCE_IMAGE_RESULT") {
		t.Fatal("all-tests-pass does not fail closed on acceptance-image")
	}
	validateDebian252Required := func(payload []byte) error {
		var candidate workflowContract
		if err := yaml.Unmarshal(payload, &candidate); err != nil {
			return err
		}
		job := candidate.Jobs["all-tests-pass"]
		values, ok := job.Needs.([]any)
		if !ok || !slices.ContainsFunc(values, func(value any) bool { return value == "debian-systemd-252" }) {
			return errors.New("all-tests-pass does not depend on debian-systemd-252")
		}
		encoded, err := yaml.Marshal(job)
		if err != nil {
			return err
		}
		text := string(encoded)
		if !strings.Contains(text, "DEBIAN_SYSTEMD_252_RESULT") || !strings.Contains(text, `test "$DEBIAN_SYSTEMD_252_RESULT" = success`) {
			return errors.New("all-tests-pass does not fail closed on the debian-systemd-252 result")
		}
		return nil
	}
	if err := validateDebian252Required(gateBytes); err != nil {
		t.Fatal(err)
	}
	mutatedGate := bytes.Replace(gateBytes, []byte("      - debian-systemd-252\n"), nil, 1)
	if bytes.Equal(mutatedGate, gateBytes) {
		t.Fatal("Debian 252 dependency mutation did not apply")
	}
	if err := validateDebian252Required(mutatedGate); err == nil {
		t.Fatal("contract accepted aggregate without the Debian 252 dependency")
	}

	if _, ok := realtiming.On["workflow_run"]; !ok {
		t.Fatal("realtiming must be causally downstream of acceptance-image")
	}
	if _, ok := realtiming.On["pull_request"]; !ok {
		t.Fatal("realtiming must expose the secretless pull_request lane")
	}
	if _, ok := realtiming.On["workflow_dispatch"]; ok {
		t.Fatal("privileged realtiming must not expose an arbitrary-SHA manual dispatch path")
	}
	if !maps.Equal(realtiming.Permissions, map[string]string{"actions": "read", "contents": "read"}) {
		t.Fatalf("realtiming permissions = %#v, want actions: read and contents: read only", realtiming.Permissions)
	}
	if _, ok := scheduled.On["schedule"]; !ok {
		t.Fatal("scheduled realtiming must retain its evidence cadence")
	}
	if _, ok := scheduled.On["workflow_dispatch"]; !ok {
		t.Fatal("scheduled realtiming must remain manually dispatchable")
	}
	realtimeText := string(realtimingBytes)
	for _, required := range []string{"workflow_run.head_sha", "workflow_run.id", "pull_request.head.sha", "pull_request.head.repo.full_name", "actions/download-artifact@", "run-id:", "acceptance-image-index-digest.txt", `test "$ECHO_REFERENCE" = "$IMAGE_NAME"`, `test "$ECHO_DIGEST" = "$(cat "$release/acceptance-image-index-digest.txt")"`, "wefty-computer-reference-", "WEFTY_OCI_COMPUTER_ARCHIVE", "WEFTY_OCI_COMPUTER_RUNTIME_RECEIPT", "wefty-computer-wayland-reference-", "WEFTY_OCI_WAYLAND_COMPUTER_ARCHIVE"} {
		if !strings.Contains(realtimeText, required) {
			t.Fatalf("realtiming is missing immutable artifact contract %q", required)
		}
	}
	for _, forbidden := range []string{"$IMAGE_NAME:$CANDIDATE_SHA", "crane pull"} {
		if strings.Contains(realtimeText, forbidden) {
			t.Fatalf("realtiming reintroduced mutable consumption %q", forbidden)
		}
	}
	for _, required := range []string{"oci-archive:$ECHO_ARCHIVE", "docker-daemon:$BASE_REFERENCE", "docker build --pull=false", "oci-archive:/tmp/wefty-service-data-numeric.oci.tar", "oci-archive:/tmp/wefty-service-data-named.oci.tar"} {
		if !strings.Contains(realtimeText, required) {
			t.Fatalf("PR realtiming must derive service-data fixtures from the downloaded archive via %q", required)
		}
	}
	if strings.Contains(realtimeText, "FROM $ECHO_REFERENCE@$ECHO_DIGEST") {
		t.Fatal("PR realtiming must not pull its PR-only base digest from GHCR")
	}
	for _, required := range []string{"repository: ${{ needs.resolve-published-artifact.outputs.source-repository }}", "ref: ${{ needs.resolve-published-artifact.outputs.candidate-sha }}", "source=pr-build", "source=published-artifact", "provenance-receipt.json", "WEFTY_REALTIME_EVIDENCE_SOURCE"} {
		if !strings.Contains(realtimeText, required) {
			t.Fatalf("shared main/PR realtiming contract is missing %q", required)
		}
	}
	for _, forbidden := range []string{"workflow_dispatch", "DISPATCH_REF", "DISPATCH_SHA", "manual-dispatch", "git merge-base --is-ancestor"} {
		if strings.Contains(realtimeText, forbidden) {
			t.Fatalf("privileged realtiming retains manual dispatch path %q", forbidden)
		}
	}
	for workflowName, workflow := range map[string]workflowContract{"PR artifact build": build, "privileged realtiming": realtiming} {
		for jobName, job := range workflow.Jobs {
			for _, step := range job.Steps {
				if strings.HasPrefix(step.Uses, "actions/cache@") {
					t.Fatalf("%s job %s restores a shared Actions cache", workflowName, jobName)
				}
				if strings.HasPrefix(step.Uses, "actions/setup-go@") && step.With["cache"] != false {
					t.Fatalf("%s job %s setup-go cache = %#v, want false", workflowName, jobName, step.With["cache"])
				}
			}
		}
	}
	if strings.Contains(realtimeText, "ref: main") {
		t.Fatal("workflow-run realtiming must check out the triggering main SHA directly")
	}
	for _, requiredPath := range []string{"runner/**", "agent/**", "l1/**", "l3/**", "cmd/wefty*/**", "serviceacceptance/**", "examples/computer*/**", "scripts/**", ".github/workflows/service-acceptance-realtiming*.yml", ".github/workflows/acceptance-image*.yml", "docs/contracts/**"} {
		if !strings.Contains(realtimeText, "- "+requiredPath) {
			t.Fatalf("PR realtiming paths are missing %q", requiredPath)
		}
	}
	prBuild := realtiming.Jobs["build-pr-artifacts"]
	if prBuild.Uses != "./.github/workflows/acceptance-image-build.yml" || prBuild.With["package_releases"] != true {
		t.Fatalf("PR realtiming artifact build = uses %q with %#v", prBuild.Uses, prBuild.With)
	}
	if prBuild.If != "github.event_name == 'pull_request' && (github.event_name != 'pull_request' || ((startsWith(github.head_ref, 'batch/') || contains(github.event.pull_request.labels.*.name, 'full-ci')) && (github.event.action != 'labeled' || github.event.label.name == 'full-ci')))" || prBuild.With["candidate_sha"] != "${{ github.event.pull_request.head.sha }}" || prBuild.With["source_repository"] != "${{ github.event.pull_request.head.repo.full_name }}" {
		t.Fatalf("PR realtiming artifact source guard = if %q with %#v", prBuild.If, prBuild.With)
	}
	for name, workflow := range map[string]workflowContract{"workflow-run": realtiming, "scheduled": scheduled} {
		if err := validateSkipGuards(t, workflow.Jobs); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
	}
	for _, sharedAnchor := range []string{"Provision pinned Linux OCI engine and probe", "Run service acceptance at production timings", "Capture Linux OCI service diagnostics", "Upload service acceptance evidence", "name: realtiming-result"} {
		if strings.Count(realtimeText, sharedAnchor) != 1 {
			t.Fatalf("main and PR lanes must share exactly one %q block", sharedAnchor)
		}
	}
	packageJob := build.Jobs["package-pr-releases"]
	packageText := marshalJob(t, packageJob)
	for _, required := range []string{"scripts/assemble-oci-index.sh", `source:"pr-build"`, "public_pull:false", "wefty-acceptance-image-release.tar", "artifact=wefty-computer-reference", "artifact=wefty-computer-wayland-reference", `$artifact-release.tar`} {
		if !strings.Contains(packageText, required) {
			t.Fatalf("secretless PR release packaging is missing %q", required)
		}
	}
	if strings.Contains(packageText, "crane") || strings.Contains(packageText, "docker login") {
		t.Fatal("PR release packaging must assemble build artifacts without a registry")
	}
	if strings.Count(packageText, `${arch}-"*`) != 2 {
		t.Fatal("PR release packaging must copy hyphenated runtime evidence for echo and Computer artifacts")
	}
	scheduledText := string(scheduledBytes)
	for _, required := range []string{"ref: refs/heads/main", "fetch-depth: 0", "git merge-base --is-ancestor", "git checkout --detach", "typed-skip: no successful acceptance-image publication exists", "acceptance-image-index-digest.txt", "$ECHO_REFERENCE@$ECHO_DIGEST", "wefty-computer-reference-", "WEFTY_OCI_COMPUTER_ARCHIVE", "WEFTY_OCI_COMPUTER_RUNTIME_RECEIPT", "wefty-computer-wayland-reference-", "WEFTY_OCI_WAYLAND_COMPUTER_ARCHIVE"} {
		if !strings.Contains(scheduledText, required) {
			t.Fatalf("scheduled realtiming is missing %q", required)
		}
	}
	if strings.Contains(scheduledText, "ref: ${{ needs.resolve-published-artifact.outputs.candidate-sha }}") || strings.Contains(scheduledText, "ref: ${{ github.event.workflow_run.head_sha }}") {
		t.Fatal("scheduled realtiming must check out the commit selected by the resolved immutable artifact")
	}
	faultSupervisorText := string(mustReadFile(t, "../scripts/oci-realtiming-fault-supervisor-v1.sh"))
	if !strings.Contains(faultSupervisorText, "readonly WEFTY_OCI_FAULT_HARNESS_VERSION=1") {
		t.Fatal("shared realtiming fault supervisor is missing its version authority")
	}
	assertAtomicFaultFailurePublications(t, faultSupervisorText)
	modernHelperPolicy := systemdpolicy.UnitPolicy(255)
	const faultSupervisorInstall = "sudo install --owner=root --group=root --mode=0755 scripts/oci-realtiming-fault-supervisor-v1.sh /usr/local/libexec/wefty-oci-fault-supervisor"
	for name, fixture := range map[string]struct {
		workflow workflowContract
		text     string
	}{"workflow-run": {realtiming, realtimeText}, "scheduled": {scheduled, scheduledText}} {
		if strings.Count(fixture.text, faultSupervisorInstall) != 1 || strings.Contains(fixture.text, "record_action_failure()") {
			t.Fatalf("%s must consume the shared versioned fault supervisor exactly once without an inline copy", name)
		}
		faultText := fixture.text + "\n" + faultSupervisorText
		jobTimeout := fixture.workflow.Jobs["service-acceptance-realtiming"].TimeoutMinutes
		goTimeout := workflowGoTestTimeoutMinutes(t, name, fixture.text, "service_acceptance_realtiming")
		if jobTimeout != 130 || jobTimeout < goTimeout+15 {
			t.Fatalf("%s realtiming timeouts: job=%dm go=%dm, want job=130m and at least 15m outer margin", name, jobTimeout, goTimeout)
		}
		for _, required := range []string{
			"StandardError=append:/tmp/wefty-oci-helper-realtiming.stderr",
			"StartLimitIntervalSec=" + modernHelperPolicy["Unit.StartLimitIntervalSec"],
			"Restart=" + modernHelperPolicy["Service.Restart"],
			"RestartSec=" + modernHelperPolicy["Service.RestartSec"],
			"RestartSteps=" + modernHelperPolicy["Service.RestartSteps"],
			"RestartMaxDelaySec=" + modernHelperPolicy["Service.RestartMaxDelaySec"],
			"if: ${{ always() && runner.os == 'Linux' }}",
			"journalctl --boot --no-pager --utc --output=short-precise",
			"-u wefty-oci-helper-realtiming.service",
			"-u wefty-test-containerd.service",
			"systemctl status --no-pager --full",
			"wefty-oci-helper.stderr.txt",
			"linux-oci-diagnostics.status.txt",
			"set +e",
			"journalctl_exit=%s\\n",
			"systemctl_status_exit=%s\\n",
			"helper_stderr_test_exit=%s\\n",
			"helper_stderr_capture_exit=%s\\n",
			"PIPESTATUS[0]",
		} {
			if !strings.Contains(fixture.text, required) {
				t.Fatalf("%s realtiming diagnostics are missing %q", name, required)
			}
		}
		diagnostics, upload := -1, -1
		for i, step := range fixture.workflow.Jobs["service-acceptance-realtiming"].Steps {
			switch step.Name {
			case "Capture Linux OCI service diagnostics":
				if step.If != "${{ always() && runner.os == 'Linux' }}" ||
					step.Env["WEFTY_REALTIME_EVIDENCE_DIR"] != "${{ runner.temp }}/service-acceptance-realtiming" ||
					!strings.Contains(step.Run, `diagnostics_status="$WEFTY_REALTIME_EVIDENCE_DIR/linux-oci-diagnostics.status.txt"`) ||
					!strings.Contains(step.Run, `: >> "$diagnostics_status"`) ||
					strings.Contains(step.Run, ` > "$diagnostics_status"`) {
					t.Fatalf("%s must preserve fault evidence in unconditional Linux diagnostics", name)
				}
				diagnostics = i
			case "Upload service acceptance evidence":
				if step.If != "${{ always() }}" || !strings.HasPrefix(step.Uses, "actions/upload-artifact@") ||
					step.With["path"] != "${{ runner.temp }}/service-acceptance-realtiming" {
					t.Fatalf("%s must upload the existing evidence directory even after failure", name)
				}
				upload = i
			}
		}
		if diagnostics < 0 || upload <= diagnostics {
			t.Fatalf("%s must capture diagnostics before uploading evidence", name)
		}
		assertRegistryFaultAction(t, name, faultText, "disable-registry",
			"iptables -I OUTPUT 1 -p tcp --dport 443 -m conntrack --ctstate NEW -m owner --uid-owner 0 -j REJECT")
		assertRegistryFaultAction(t, name, faultText, "enable-registry",
			"iptables -D OUTPUT -p tcp --dport 443 -m conntrack --ctstate NEW -m owner --uid-owner 0 -j REJECT")
		assertAllPort443RulesOwnerScoped(t, name, faultText)
		for _, required := range []string{
			"sudo iptables -I OUTPUT 1 -p tcp --dport 443 -m conntrack --ctstate NEW -m owner --uid-owner 0 -j REJECT",
			"sudo iptables -D OUTPUT -p tcp --dport 443 -m conntrack --ctstate NEW -m owner --uid-owner 0 -j REJECT",
			`runner_job_uid="$(id -u)"`, "::error::the workflow job is unexpectedly running as root",
			"::error::Runner.Listener process was not found", "::error::Runner.Listener uid could not be read",
			"::error::Runner.Listener owner could not be read", "::error::Runner.Listener is unexpectedly running as root",
			"runner_job_uid=%s\\nrunner_listener_uid=%s\\nrunner_listener_owner=%s\\n",
			"WEFTY_OCI_PROVISION_RECEIPT=%s\\n",
			"systemctl is-active --quiet wefty-oci-helper-realtiming.socket",
			"reproduce-helper-start-burst:[1-9]*",
			"manufacture-computer-allocation-mismatch:wefty-computer-disk-*",
			"kill-helper:native-lost-attempt-sweep", "kill-helper:native-computer-helper-death",
			"kill-helper:service-restart-survival", "kill-helper:service-reconfiguration-reset", "kill-helper:service-l1-fresh-attempt",
			"assert-helper-units-active",
			"stop-helper-topology",
			"stop-helper-service-keep-socket",
			"if ! systemctl stop wefty-oci-helper-realtiming.service; then",
			`"/tmp/wefty-oci-faults/$action.failed"`,
			"start-helper-topology",
		} {
			if !strings.Contains(faultText, required) {
				t.Fatalf("%s realtiming provisioning is missing %q", name, required)
			}
		}
		if strings.Contains(faultText, "systemctl reset-failed wefty-oci-helper-realtiming.service") {
			t.Fatalf("%s helper fault path masks the service start counter", name)
		}
		if strings.Contains(faultText, "systemctl is-active --quiet wefty-oci-helper-realtiming.service && exit 1 || true") ||
			strings.Contains(faultText, "systemctl is-active --quiet wefty-oci-helper-realtiming.socket && exit 1 || true") {
			t.Fatalf("%s topology fault exits its long-lived supervisor instead of recording .failed", name)
		}
	}
	for name, workflow := range map[string]workflowContract{"workflow-run": realtiming, "scheduled": scheduled} {
		workflowText := realtimeText
		if name == "scheduled" {
			workflowText = scheduledText
		}
		for _, required := range []string{"{os: ubuntu-24.04, image: xfce}", "{os: ubuntu-24.04, image: wayland}", "WEFTY_OCI_COMPUTER_VARIANT", "wayland_computer_release/amd64-runtime.json", "ubuntu-24.04-xfce-", "ubuntu-24.04-wayland-"} {
			if !strings.Contains(workflowText, required) {
				t.Fatalf("%s realtiming image dimension is missing %q", name, required)
			}
		}
		result, ok := workflow.Jobs["realtiming-result"]
		if !ok {
			t.Fatalf("%s realtiming has no fail-closed result job", name)
		}
		needs := stringSlice(t, result.Needs)
		if !slices.Contains(needs, "resolve-published-artifact") || !slices.Contains(needs, "service-acceptance-realtiming") ||
			!slices.Contains(needs, "fabric-machine-identity") || !slices.Contains(needs, "fabric-person-identity") ||
			!strings.Contains(result.If, "always()") {
			t.Fatalf("%s realtiming result dependencies/guard = %#v if=%q", name, needs, result.If)
		}
		resultText := marshalJob(t, result)
		for _, required := range []string{"ARTIFACT_AVAILABLE", "$ARTIFACT_AVAILABLE", "= true",
			"REALTIMING_RESULT", "$REALTIMING_RESULT", "= success", "check-linux-computer-receipt.sh", "linux-computer-matrix.json",
			"check-fabric-identity-receipt.sh", "fabric-identity-receipt.json", "MACHINE_RESULT", "PERSON_RESULT",
			"check-native-linux-oci-receipt.sh", "native-linux-oci.txt", "oci-service-publication-linux.txt", "oci-service-l1-agent-linux.txt", "linux-computer-receipt-xfce", "linux-computer-receipt-wayland", "xfce", "wayland",
			"assemble-oci-acceptance-matrix.sh", "check-oci-acceptance-matrix.sh", "oci-acceptance-matrix.json", "$RUNNER_ENVIRONMENT",
			"helper-restart-timeline.txt", "observed_startup_failures=6", "startup_failure_arm=6", "fault_1_kill_to_verified_ready_elapsed_ns", "fault_1_kill_to_verified_ready_bound_ns",
			"capability_reason=helper_unit_unavailable", "lane_helper_kill_action_set", "lane_product_path_fault_actions=1", "disk_quarantine_action=quarantined", "elapsed <= bound"} {
			if !strings.Contains(resultText, required) {
				t.Fatalf("%s realtiming result does not fail closed on %q", name, required)
			}
		}
	}
	for _, required := range []string{"$IMAGE_NAME@$index_digest", "--probe-reference \"$IMAGE_NAME\"", "bin/wefty", "wefty-acceptance-image-release.tar", "Public GHCR verification failed"} {
		if !strings.Contains(string(imageBytes), required) {
			t.Fatalf("publication contract is missing %q", required)
		}
	}
	for _, required := range []string{"publish-reference-computer", "$COMPUTER_IMAGE_NAME@$index_digest", "wefty-computer-reference.oci.tar", "wefty-computer-reference-release.tar", "computer-image-receipt.json", "reference-computer-platform-build"} {
		if !strings.Contains(string(imageBytes), required) {
			t.Fatalf("reference Computer publication contract is missing %q", required)
		}
	}
	for _, required := range []string{"publish-wayland-reference-computer", "$WAYLAND_COMPUTER_IMAGE_NAME@$index_digest", "wefty-computer-wayland-reference.oci.tar", "wefty-computer-wayland-reference-release.tar", "wayland-computer-image-receipt.json", "furniture_assertion"} {
		if !strings.Contains(string(imageBytes), required) {
			t.Fatalf("Wayland reference Computer publication contract is missing %q", required)
		}
	}
	assertFileContains(t, "../runner/ocihelper/containerd_engine_realtiming_linux_test.go", "exec /usr/local/bin/wefty-echo-service", "published-echo-service:", "clean-cache wefty node load-image")
	assertFileContains(t, "../runner/ocihelper/containerd_engine_realtiming_linux_test.go", "CodeImageUnavailable", "ImageFailureNetwork", "WEFTY_OCI_PROVISION_RECEIPT", `evidenceSource := os.Getenv("WEFTY_REALTIME_EVIDENCE_SOURCE")`, `registryEvidence := fmt.Sprintf("pull_from_empty=true\npull_import_digest_equal=true\nimage_pull_reference=%s\nimage_import_reference=%s\n", imagePullReference, imageImportReference)`, "pull_from_empty=NOT-RUN\\npull_from_empty_reason=pr-build: image not published")
	assertFileContains(t, "../runner/ocihelper/containerd_engine_realtiming_linux_test.go", "Start the archive row from an empty root", `requestRootFault(t, "reset-containerd")`, "wiped-cache binding reconciliation")
	assertFileContains(t, "../runner/ocihelper/containerd_engine_realtiming_linux_test.go", "TestNativeLinuxHelperRestartsAcrossLaneFaultBudget", "historicalRapidStartupFailures = 6", "fault_1_kill_to_verified_ready_elapsed_ns", "CapabilityReasonHelperUnitUnavailable")
	assertFileNotContains(t, "../runner/ocihelper/containerd_engine_realtiming_linux_test.go", `strings.Replace(evidence, "pull_from_empty=true\\n"`)
	assertFileContains(t, "../runner/ocihelper/containerd_engine_realtiming_linux_test.go", "WEFTY_OCI_COMPUTER_REFERENCE", "exerciseNativeLinuxReferenceComputer", "ComputerStartupReadinessTimeout", "assertReferenceComputerWireNegatives")
	assertFileContains(t, "../runner/ocihelper/containerd_engine_realtiming_linux_test.go", "WEFTY_OCI_WAYLAND_COMPUTER_REFERENCE", `exerciseNativeLinuxReferenceComputer(t, ctx, session, adapter, "wayland"`, "wayland_computer_reference_wire_negatives=true")
	assertFileContains(t, "../agent/oci_service_publication_acceptance_test.go", `trap 'exit 143' TERM; while :; do sleep 0.1; done`, "restart_requested=true", `kill "$server" 2>/dev/null || true`, "term_kill_log_evidence_incomplete=%t", "term_kill_log_seal_pairing=%t", "term_kill_stdout_log=%t", "term_kill_stderr_log=%t")
	assertFileNotContains(t, "../agent/oci_service_publication_acceptance_test.go", `kill "$(cat /tmp/wefty-httpd.pid)"`)
	assertFileMatches(t, "../examples/oci-echo-service/Dockerfile", `(?m)^# syntax=.*@sha256:[0-9a-f]{64}$`, `(?m)^ARG GO_IMAGE=.*@sha256:[0-9a-f]{64}$`, `(?m)^ARG BUSYBOX_IMAGE=.*@sha256:[0-9a-f]{64}$`)
	assertFileMatches(t, "../examples/computer/Dockerfile", `(?m)^# syntax=.*@sha256:[0-9a-f]{64}$`, `(?m)^ARG DEBIAN_IMAGE=.*@sha256:[0-9a-f]{64}$`)
	assertFileMatches(t, "../examples/computer-wayland/Dockerfile", `(?m)^# syntax=.*@sha256:[0-9a-f]{64}$`, `(?m)^ARG DEBIAN_IMAGE=.*@sha256:[0-9a-f]{64}$`)
	assertFileContains(t, "../examples/computer/Dockerfile", "snapshot.debian.org/archive/debian/20260827T000000Z", "ARG SOURCE_DATE_EPOCH=0", "chromium=", "/var/log/dpkg.log", "/var/log/alternatives.log", "/var/log/apt/*")
	assertFileContains(t, "../examples/computer/entrypoint.sh", "WEFTY_COMPUTER_VIEW_PORT", "WEFTY_COMPUTER_CONTROL_PORT", "/wefty/service", "DISPLAY=:$view_port", "export DISPLAY")
	assertFileContains(t, "../examples/computer/fixtures/entrypoint.sh", "DISPLAY=:$view_port", "export DISPLAY")
	for _, path := range []string{"../examples/computer/entrypoint.sh", "../examples/computer/fixtures/entrypoint.sh", "../examples/computer-wayland/entrypoint.sh", "../examples/computer-wayland/entrypoint-fixture.sh"} {
		assertFileContains(t, path, "wait || true\n  chmod -R u+rwX,go+rwX /wefty/service")
	}
	assertFileContains(t, "../examples/computer/rfb-websocket.py", `target.path != "/websockify"`, `"binary" not in offered`, "BinaryOnlyWebSocket")
	assertFileContains(t, "../examples/computer/rfb-backend.py", `command.append("-viewonly")`, "socket.AF_UNIX")
	assertFileContains(t, "../examples/computer/rfb-backend.py", `os.environ["WEFTY_COMPUTER_VIEW_PORT"]`)
	assertFileNotContains(t, "../examples/computer/Dockerfile", "DISPLAY=:99")
	assertFileContains(t, "../examples/computer/watch-driver.py", "/wefty/control/driver.json", "fingerprint", "os.replace", `type(value["version"]) is not int`, `type(value["human_driving"]) is not bool`)
	for _, path := range []string{"../examples/computer/entrypoint.sh", "../examples/computer/watch-driver.py", "../examples/computer/rfb-websocket.py"} {
		assertFileNotContains(t, path, "WEFTY_CONFORMANCE_MUTATION")
	}
	for _, path := range []string{"../examples/computer/fixtures/entrypoint.sh", "../examples/computer/fixtures/watch-driver.py", "../examples/computer/fixtures/rfb-websocket.py"} {
		assertFileContains(t, path, "WEFTY_CONFORMANCE_MUTATION")
	}
	assertFileContains(t, "../examples/computer/oracle.html", `data-wefty-input-oracle="v1"`, "events=0 bytes=0 hash=00000000")
	assertFileContains(t, "../examples/computer/pointer-oracle.py", "XQueryPointer", "input-oracle.json", "os.replace")
	assertFileContains(t, "../examples/computer/pointer-oracle.py", `os.environ["WEFTY_COMPUTER_VIEW_PORT"]`)
	assertFileContains(t, "../examples/computer-wayland/Dockerfile", "snapshot.debian.org/archive/debian/20260827T000000Z", "wayvnc=0.9.1-1", "sway=1.10.1-2", "wev=", "ARG MISE_VERSION=2026.8.14", "wefty-verify-licenses", "ldconfig -p", "/usr/local/lib/libneatvnc.so.0", "non-dpkg-components.tsv", "mise-MIT.txt", "wefty-Apache-2.0.txt", "rm -f \"/usr/lib/$multiarch/libneatvnc.so\"*")
	assertFileNotContains(t, "../examples/computer-wayland/Dockerfile", "LD_LIBRARY_PATH", "ADD --chmod")
	waylandDockerfile, err := os.ReadFile("../examples/computer-wayland/Dockerfile")
	if err != nil {
		t.Fatal(err)
	}
	if strings.Count(string(waylandDockerfile), "/var/cache/ldconfig/aux-cache") != 2 {
		t.Fatal("Wayland image must remove ldconfig's nondeterministic cache after both invocations")
	}
	assertFileContains(t, "../examples/computer-wayland/Dockerfile", "WLR_BACKENDS=headless", "WLR_RENDERER=pixman", "WLR_HEADLESS_OUTPUTS=1")
	assertFileContains(t, "../examples/computer-wayland/entrypoint.sh", "wayvnc -w", "--disable-input", "--class=chromium", "--app=http://127.0.0.1:18888/", "WEFTY_COMPUTER_VIEW_PORT", "WEFTY_COMPUTER_CONTROL_PORT", "surface-ready", "surface-failure", "surface_wait=45", "within 45 seconds", "view-edge-ready", "control-edge-ready")
	assertFileContains(t, "../examples/computer-wayland/entrypoint-fixture.sh", "WEFTY_CONFORMANCE_MUTATION", "--class=chromium", "--app=http://127.0.0.1:18888/", "surface-failure", "oracle_wait=45", "within 45 seconds", "wefty-view-proxy")
	assertFileContains(t, "../examples/computer/fixtures/Dockerfile", "view-proxy-fixture.py", "/usr/local/libexec/wefty-view-proxy", "wefty-xfce-entrypoint-fixture", "wefty-xfce-watch-driver-fixture", "wefty-xfce-rfb-websocket-fixture")
	assertFileNotContains(t, "../examples/computer-wayland/entrypoint.sh", "WEFTY_CONFORMANCE_MUTATION", "WEFTY_WAYVNC_RECORD_INPUT")
	assertFileContains(t, "../examples/computer-wayland/watch-driver.py", "/wefty/control/driver.json", "type(value[\"version\"]) is not int", "fingerprint", "os.replace")
	assertFileContains(t, "../examples/computer-wayland/patches/neatvnc-rfb-websocket-v1.patch", "GET /websockify", "Sec-WebSocket-Protocol: binary", "WS_OPCODE_TEXT", "wefty_mutation_hooks", "view-edge-ready", "control-edge-ready")
	assertFileNotContains(t, "../examples/computer-wayland/patches/neatvnc-rfb-websocket-v1.patch", "WEFTY_WAYVNC_RECORD_INPUT", "native-input-events")
	assertFileContains(t, "../examples/computer-wayland/surface.py", "input-oracle.json", `"ready": False`, `INPUT["ready"] = True`, "def wefty_record_input", "Record wev keys or pointer facts from the focused Chromium client", `"wev"`, "wl_keyboard", "secrets.token_hex(32)", "secrets.compare_digest", "wayland-surface-focus-convergence-failed", "focus_input_observer", `'[app_id="wev"] focus'`, `self.path not in ("/surface-ready", "/input")`, "agent-state-surface.json", "theme-surface.json", "os.replace")
	assertFileNotContains(t, "../examples/computer-wayland/surface.py", "wl_pointer", "POINTER_MOTION")
	assertFileContains(t, "../examples/computer-wayland/oracle.html", "__WEFTY_INPUT_NONCE__", "inputNonce", "pointermove", "pointerdown", "pointerup", "window.outerHeight - window.innerHeight", "'/input'", "'/surface-ready'")
	assertFileNotContains(t, "../examples/computer-wayland/oracle.html", "keydown", "keyup")
	assertFileContains(t, "../examples/computer-wayland/sway-config", `title="^Wefty Wayland Computer$"`, "border none", "fullscreen enable", `app_id="wev"`, "opacity set 0.0", "floating enable", "resize set width 32 px height 32 px", "focus")
	assertFileContains(t, "../examples/computer-wayland/LICENSES.md", "Herdr", "Apache-2.0", "no code or assets copied", "no code, assets, installer, name, or branding copied")
	assertFileContains(t, "../scripts/test-computer-wayland-furniture.sh", "gpu_device_absent=$(docker exec", "agent_states_observed=$(docker exec", "agent_states_observed:$agent_states_observed", "self_reconfiguration_observed=$(docker exec", "crash_briefing_observed=$(docker exec", "mise_stubs_present=$(docker exec", "license_manifest_present=$(docker exec", "test ! -e /dev/dri", "agent-state-surface.json", "theme-surface.json", "crash-briefing.json", "idle_rss_bytes", "wefty-verify-licenses --check", `type == "number"`)
	assertFileContains(t, "../scripts/test-computer-image-runtime.sh", "cmd/wefty-computer-conformance", "--input-oracle-path", "--driver-oracle-path", "--repair-image", "teardown-permission-repair", "executed_rows", "check-computer-image-runtime-evidence.sh", "Dockerfile.wayland-text", "checker_wall_seconds", "runtime teardown failed", "docker rmi")
	runtimeWrapper, err := os.ReadFile("../scripts/test-computer-image-runtime.sh")
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.Count(string(runtimeWrapper), "grep -Fq 'runtime teardown failed'"); got != 2 {
		t.Fatalf("runtime wrapper fatal teardown patterns = %d, want 2 exact anchored patterns", got)
	}
	for _, path := range []string{"../docs/contracts/computer-image.md", "../docs/guides/computer-images.md"} {
		assertFileContains(t, path, "version", "human_driving", "generation", "fingerprint", "classification", "lowercase", "exact bytes", "valid", "malformed", "unknown-version", "missing", "sentinel")
	}
	assertFileContains(t, "../docs/guides/computer-images.md", "Bring-your-own desktop is the product", "not a required base image", "CPU rendering", "--no-sandbox", "wefty-computer-conformance", "--repair-image", "GPU-free Wayland")
	assertFileContains(t, "../docs/guides/computer-images.md", "docker buildx create", "tonistiigi/binfmt@sha256:", "--input-oracle-path", "NOT-RUN", "operator-owned")
	assertFileContains(t, "../runner/ocihelper/containerd_engine_realtiming_linux_test.go", "RunComputerServiceRealtiming", "computer_reference_publication_loss_recovery=%t", "computer_reference_helper_stop_start_profile_sign_in_rootfs=%t", "activeReadinessBudget := activeRequest.InitialDeadman", "time.NewTimer(activeReadinessBudget)")
	assertFileContains(t, "../docs/runbooks/oci-node.md", "wefty node load-image", "acceptance-image-index-digest.txt", "--reference", "keyed by the name the archive itself carries")
	assertFileContains(t, "../docs/acceptance/m3-lima-transport.md", "acceptance-image-index-digest.txt", "computer-image-index-digest.txt", "wefty-computer-reference.oci.tar", "atomically within 60 seconds", "carries its own published tag")
}

func TestHelperSystemdPolicyPlacementAndCrossSourceDrift(t *testing.T) {
	modernWant := helperUnitStopAndRestartPolicy(255)
	// Every source of a helper unit -- the two shipped renderers and the two
	// workflow-written realtiming fixtures -- matches the shared authority key
	// for key. There is no exemption: a lane whose helper can hot-loop its boot
	// barrier is not running the policy the product ships (#412).
	for name, path := range map[string]string{
		"pr-realtiming": "../.github/workflows/service-acceptance-realtiming.yml",
		"scheduled":     "../.github/workflows/service-acceptance-realtiming-scheduled.yml",
	} {
		got := helperServicePolicySections(t, path)
		if !maps.Equal(got["Unit"], modernWant["Unit"]) || !maps.Equal(got["Service"], modernWant["Service"]) {
			t.Fatalf("%s helper policy sections = %#v, want %#v", name, got, modernWant)
		}
		assertHelperPolicyMutationRejected(t, name, string(mustReadFile(t, path)))
	}
	nativeConfig := linuxunit.Config{AgentPath: "/usr/local/bin/wefty-agent", OperatorUser: "wefty", OperatorGroup: "wefty", OperatorUID: 1000, OperatorGID: 1000,
		WorkingDirectory: "/var/lib/wefty", ContainerdAddress: "/run/containerd/containerd.sock", ContainerdStateRoot: "/run/containerd", RuntimeRoot: "/var/lib/wefty/oci"}
	for _, version := range []int{255, 252} {
		nativeConfig.SystemdVersion = version
		units, err := linuxunit.Render(nativeConfig)
		if err != nil {
			t.Fatal(err)
		}
		limaUnit := lima.RenderGuestHelperServiceUnit(lima.GuestHelperInstallConfig{HostMountRoot: "/Users/operator/mounts", GuestUID: 1000, SystemdVersion: version})
		for name, text := range map[string]string{fmt.Sprintf("native-systemd-%d", version): string(units.HelperService), fmt.Sprintf("lima-systemd-%d", version): string(limaUnit)} {
			got, err := parseHelperServicePolicySections(text)
			if err != nil {
				t.Fatalf("%s: %v", name, err)
			}
			want := helperUnitStopAndRestartPolicy(version)
			if !maps.Equal(got["Unit"], want["Unit"]) || !maps.Equal(got["Service"], want["Service"]) {
				t.Fatalf("%s policy=%#v", name, got)
			}
			assertHelperPolicyMutationRejected(t, name, text)
		}
	}
	for _, version := range []int{255, 252} {
		if got, want := linuxunit.HelperRestartPolicy(version), systemdpolicy.Render(version); got != want {
			t.Fatalf("systemd %d helper policy = %q, want shared authority %q", version, got, want)
		}
	}
	takeover := ocihelper.TakeoverTimeoutForReap(ocihelper.DefaultReapTimeout)
	composed := linuxunit.HelperSaturatedRestartDelaySum + ocihelper.DefaultReapTimeout + linuxunit.HelperRestartTakeoverMargin
	if composed > takeover || linuxunit.HelperSaturatedRestartDelaySum != 7*time.Second {
		t.Fatalf("saturated helper restart derivation = delays %s + reap %s + margin %s = %s, takeover %s",
			linuxunit.HelperSaturatedRestartDelaySum, ocihelper.DefaultReapTimeout, linuxunit.HelperRestartTakeoverMargin, composed, takeover)
	}
}

func assertAtomicFaultFailurePublications(t *testing.T, text string) {
	t.Helper()
	failureTarget := regexp.MustCompile(`(?:\$action|\$\{action\})\.failed(?:["'[:space:]]|$)`)
	directFailurePublisher := regexp.MustCompile(`(?:^|[[:space:];|&])(?:[^[:space:];|&]*/)?(cp|tee)(?:[[:space:]]|$)`)
	validate := func(candidate string) error {
		for lineNumber, raw := range strings.Split(candidate, "\n") {
			line := strings.TrimSpace(raw)
			if failureTarget.MatchString(line) && (strings.Contains(line, ">") || directFailurePublisher.MatchString(line)) {
				return fmt.Errorf("line %d writes .failed directly: %s", lineNumber+1, line)
			}
		}
		if !strings.Contains(candidate, "$action.failed.tmp.$$") || !strings.Contains(candidate, `mv "$temporary" "/tmp/wefty-oci-faults/$action.failed"`) {
			return errors.New("record_action_failure lacks durable temporary publication")
		}
		return nil
	}
	if err := validate(text); err != nil {
		t.Fatal(err)
	}
	mutated := strings.Replace(text, "record_action_failure 'kill-shim requires an exact workload Job binding'", `printf '%s\n' 'kill-shim requires an exact workload Job binding' > "/tmp/wefty-oci-faults/$action.failed"`, 1)
	if mutated == text {
		t.Fatal("atomic failure publication mutation control did not apply")
	}
	if err := validate(mutated); err == nil {
		t.Fatal("direct .failed publication mutation was accepted")
	}
	bracedMutation := strings.Replace(mutated, "$action.failed\"", "${action}.failed\"", 1)
	if bracedMutation == mutated || validate(bracedMutation) == nil {
		t.Fatal("braced direct .failed publication mutation was accepted")
	}
	for name, command := range map[string]string{
		"cp":  `cp /tmp/injected-failure "/tmp/wefty-oci-faults/$action.failed"`,
		"tee": `printf '%s\n' injected-failure | tee "/tmp/wefty-oci-faults/${action}.failed"`,
	} {
		t.Run(name, func(t *testing.T) {
			mutation := strings.Replace(text, "record_action_failure 'kill-shim requires an exact workload Job binding'", command, 1)
			if mutation == text {
				t.Fatal("direct .failed publication mutation control did not apply")
			}
			if err := validate(mutation); err == nil {
				t.Fatalf("direct %s .failed publication was accepted", name)
			}
		})
	}
}

// helperUnitStopAndRestartPolicy is the shared restart authority plus the stop
// semantics every helper unit carries. KillMode=mixed sends the stop's SIGTERM
// to the helper alone, so work it is finishing -- a session reap and the
// short-lived ip/iptables children it runs -- is not signalled underneath it
// and the stop ends inactive rather than failed (#579). It lives beside the
// restart policy rather than in it: doctor's restart-policy drift finding must
// not start flagging nodes installed before the stop semantics were pinned.
func helperUnitStopAndRestartPolicy(systemdVersion int) map[string]map[string]string {
	want := splitQualifiedPolicy(systemdpolicy.UnitPolicy(systemdVersion))
	want["Service"]["KillMode"] = "mixed"
	return want
}

func splitQualifiedPolicy(policy map[string]string) map[string]map[string]string {
	result := map[string]map[string]string{"Unit": {}, "Service": {}}
	for qualified, value := range policy {
		section, key, ok := strings.Cut(qualified, ".")
		if ok {
			result[section][key] = value
		}
	}
	return result
}

func TestOCIHelperWireErrorCodeVocabularyMatchesContract(t *testing.T) {
	protocol := string(mustReadFile(t, "../runner/ocihelper/protocol.go"))
	constantPattern := regexp.MustCompile(`(?m)^\s+Code\w+\s+ErrorCode = "([a-z_]+)"$`)
	var implemented []string
	for _, match := range constantPattern.FindAllStringSubmatch(protocol, -1) {
		implemented = append(implemented, match[1])
	}
	contract := string(mustReadFile(t, "../docs/contracts/oci-helper-protocol.md"))
	start := strings.Index(contract, "The closed wire error-code vocabulary is ")
	if start < 0 {
		t.Fatal("OCI helper contract is missing its closed wire error-code paragraph")
	}
	end := strings.Index(contract[start:], "Adding a code requires")
	if end < 0 {
		t.Fatal("OCI helper contract is missing its closed wire error-code paragraph")
	}
	codePattern := regexp.MustCompile("`([a-z_]+)`")
	var documented []string
	for _, match := range codePattern.FindAllStringSubmatch(contract[start:start+end], -1) {
		documented = append(documented, match[1])
	}
	if !slices.Equal(documented, implemented) {
		t.Fatalf("documented OCI helper wire codes = %v, want implementation order %v", documented, implemented)
	}
}

func mustReadFile(t *testing.T, path string) []byte {
	t.Helper()
	payload, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return payload
}

func assertHelperPolicyMutationRejected(t *testing.T, name, text string) {
	t.Helper()
	needle := "RestartSec=250ms"
	if !strings.Contains(text, needle) {
		needle = "RestartSec=1s"
	}
	mutated := strings.Replace(text, needle, needle+"\nRestartSec=30s", 1)
	if _, err := parseHelperServicePolicySections(mutated); err == nil {
		t.Fatalf("%s late policy mutation was accepted", name)
	}
}

func helperServicePolicySections(t *testing.T, path string) map[string]map[string]string {
	t.Helper()
	payload, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	sections, err := parseHelperServicePolicySections(string(payload))
	if err != nil {
		t.Fatalf("%s: %v", path, err)
	}
	return sections
}

func parseHelperServicePolicySections(text string) (map[string]map[string]string, error) {
	description := strings.Index(text, "Description=Wefty privileged OCI helper")
	if description < 0 {
		description = strings.Index(text, "Description=Wefty OCI helper realtiming service")
	}
	if description < 0 {
		return nil, errors.New("no privileged helper unit")
	}
	start := strings.LastIndex(text[:description], "[Unit]")
	if start < 0 {
		return nil, errors.New("helper policy bounds were not found")
	}
	sections := map[string]map[string]string{"Unit": {}, "Service": {}}
	seen := map[string]map[string]int{"Unit": {}, "Service": {}}
	seenSections := map[string]bool{}
	installSeen := false
	section := ""
	for _, raw := range strings.Split(text[start:], "\n") {
		line := strings.TrimSpace(raw)
		if line == "UNIT" || line == "`)" || line == "`)," {
			break
		}
		if line == "[Install]" {
			installSeen = true
			section = "Install"
			continue
		}
		if line == "[Unit]" || line == "[Service]" {
			section = strings.Trim(line, "[]")
			if seenSections[section] || installSeen {
				return nil, fmt.Errorf("helper policy repeats or reopens [%s] after [Install]", section)
			}
			seenSections[section] = true
			continue
		}
		key, value, ok := strings.Cut(line, "=")
		if !ok || section == "" {
			continue
		}
		switch key {
		case "StartLimitIntervalSec", "StartLimitBurst", "Restart", "RestartSec", "RestartSteps", "RestartMaxDelaySec", "RestartPreventExitStatus", "KillMode":
			if installSeen {
				return nil, fmt.Errorf("helper policy key %s appears after [Install]", key)
			}
			seen[section][key]++
			if seen[section][key] != 1 {
				return nil, fmt.Errorf("helper policy duplicates %s in [%s]", key, section)
			}
			sections[section][key] = value
		}
	}
	return sections, nil
}

func TestHelperSystemdPolicyParserRejectsLateLastWinsOverrides(t *testing.T) {
	_, err := parseHelperServicePolicySections(`[Unit]
Description=Wefty privileged OCI helper
StartLimitIntervalSec=0
[Service]
Restart=on-failure
RestartSec=250ms
RestartSteps=6
RestartMaxDelaySec=1s
RestartSec=30s
StartLimitBurst=1
[Install]
WantedBy=multi-user.target
`)
	if err == nil || !strings.Contains(err.Error(), "duplicates RestartSec") {
		t.Fatalf("late last-wins override was accepted: %v", err)
	}
}

func TestHelperSystemdPolicyParserRejectsServiceReopenedAfterInstall(t *testing.T) {
	_, err := parseHelperServicePolicySections(`[Unit]
Description=Wefty privileged OCI helper
StartLimitIntervalSec=0
[Service]
Restart=on-failure
RestartSec=250ms
RestartSteps=6
RestartMaxDelaySec=1s
[Install]
WantedBy=multi-user.target
[Service]
RestartMaxDelaySec=9s
UNIT
`)
	if err == nil || !strings.Contains(err.Error(), "after [Install]") {
		t.Fatalf("post-install service override was accepted: %v", err)
	}
}

func assertWaylandFurnitureInvocations(t *testing.T, workflowName string, workflow workflowContract) {
	t.Helper()
	const command = "scripts/test-computer-wayland-furniture.sh"
	wantArguments := []string{
		`--image "$pinned_reference"`,
		`--arch "$ARCH"`,
		`--conformance-receipt "$evidence/${ARCH}-runtime.json"`,
		`--output "$evidence/${ARCH}-furniture.json"`,
		`--metrics-output "$evidence/${ARCH}-metrics.json"`,
	}

	var invocations []string
	for _, job := range workflow.Jobs {
		for _, step := range job.Steps {
			lines := strings.Split(step.Run, "\n")
			for index := 0; index < len(lines); index++ {
				line := strings.TrimSpace(lines[index])
				if !strings.HasPrefix(line, command+" ") {
					continue
				}
				invocation := strings.TrimSpace(strings.TrimSuffix(line, `\`))
				for strings.HasSuffix(line, `\`) {
					index++
					if index == len(lines) {
						t.Fatalf("%s has an unterminated %s invocation", workflowName, command)
					}
					line = strings.TrimSpace(lines[index])
					invocation += " " + strings.TrimSpace(strings.TrimSuffix(line, `\`))
				}
				invocations = append(invocations, invocation)
			}
		}
	}
	if len(invocations) != 1 {
		t.Fatalf("%s %s invocation count = %d, want 1", workflowName, command, len(invocations))
	}
	for _, required := range wantArguments {
		if !strings.Contains(invocations[0], required) {
			t.Fatalf("%s %s invocation is missing %q: %s", workflowName, command, required, invocations[0])
		}
	}
}

func assertRegistryFaultAction(t *testing.T, workflowName, workflowText, action, want string) {
	t.Helper()
	body := workflowCaseActionBody(t, workflowName, workflowText, action)
	var portRules []string
	for _, line := range strings.Split(body, "\n") {
		line = strings.TrimSpace(line)
		if strings.HasPrefix(line, "iptables ") && strings.Contains(line, "--dport 443") {
			portRules = append(portRules, line)
		}
	}
	if !slices.Equal(portRules, []string{want}) {
		t.Fatalf("%s %s port-443 rules = %#v, want %q", workflowName, action, portRules, want)
	}
}

func assertAllPort443RulesOwnerScoped(t *testing.T, workflowName, workflowText string) {
	t.Helper()
	for _, line := range strings.Split(workflowText, "\n") {
		line = strings.TrimSpace(line)
		if strings.Contains(line, "iptables ") && strings.Contains(line, "--dport 443") &&
			(!strings.Contains(line, "-m owner") || !strings.Contains(line, "--uid-owner 0")) {
			t.Fatalf("%s realtiming has a port-443 rule outside the root-owner fault scope: %q", workflowName, line)
		}
	}
}

func workflowGoTestTimeoutMinutes(t *testing.T, workflowName, workflowText, buildTag string) int {
	t.Helper()
	matches := regexp.MustCompile(`(?m)\bgo test [^\n]*-timeout=([0-9]+)m[^\n]*-tags=`+regexp.QuoteMeta(buildTag)+`\b`).FindAllStringSubmatch(workflowText, -1)
	if len(matches) != 1 {
		t.Fatalf("%s realtiming go test timeout count = %d, want 1", workflowName, len(matches))
	}
	duration, err := time.ParseDuration(matches[0][1] + "m")
	if err != nil {
		t.Fatalf("%s realtiming go test timeout: %v", workflowName, err)
	}
	return int(duration / time.Minute)
}

func workflowCaseActionBody(t *testing.T, workflowName, workflowText, action string) string {
	t.Helper()
	var bodies []string
	lines := strings.Split(workflowText, "\n")
	for index := 0; index < len(lines); index++ {
		if strings.TrimSpace(lines[index]) != action+")" {
			continue
		}
		start := index + 1
		for index = start; index < len(lines) && strings.TrimSpace(lines[index]) != ";;"; index++ {
		}
		if index == len(lines) {
			t.Fatalf("%s %s case body has no terminator", workflowName, action)
		}
		bodies = append(bodies, strings.Join(lines[start:index], "\n"))
	}
	if len(bodies) != 1 {
		t.Fatalf("%s %s case body count = %d, want 1", workflowName, action, len(bodies))
	}
	return bodies[0]
}

func TestReferenceComputerPublisherConsumesRealCheckerReceipt(t *testing.T) {
	_, imageBytes := readWorkflow(t, "../.github/workflows/acceptance-image.yml")
	matches := regexp.MustCompile(`receipt_assertion='([^']+)'`).FindAllSubmatch(imageBytes, -1)
	if len(matches) != 2 {
		t.Fatalf("publisher receipt_assertions = %d, want XFCE and Wayland", len(matches))
	}
	if string(matches[0][1]) != string(matches[1][1]) {
		t.Fatal("XFCE and Wayland publishers enforce different runtime receipts")
	}
	assertion := string(matches[0][1]) + " and .elf_e_machine == 62"
	recorder := computerconformance.NewRecorder("reference", "docker", "linux/amd64", time.Unix(1, 0))
	for _, definition := range computerconformance.CheckCatalog {
		status, detail := computerconformance.StatusPass, "observed"
		if definition.Scope == computerconformance.ScopeProfile {
			status, detail = computerconformance.StatusNotRun, computerconformance.ContainerdProfileNotRun
		}
		if err := recorder.Record(definition.ID, status, detail); err != nil {
			t.Fatal(err)
		}
	}
	recorder.RecordReadiness(false, time.Second)
	recorder.RecordPersistence(true, true)
	recorder.RecordEdgeRecovery(true)
	payload, err := computerconformance.Marshal(recorder.Finish(time.Unix(2, 0)))
	if err != nil {
		t.Fatal(err)
	}
	var conformant map[string]any
	if err := json.Unmarshal(payload, &conformant); err != nil {
		t.Fatal(err)
	}
	conformant["digest"], conformant["elf_e_machine"] = "sha256:good", 62
	valid := func(value map[string]any) bool {
		payload, err := json.Marshal(value)
		if err != nil {
			t.Fatal(err)
		}
		command := exec.Command("jq", "-e", "--arg", "digest", "sha256:good", assertion)
		command.Stdin = bytes.NewReader(payload)
		return command.Run() == nil
	}
	if !valid(conformant) {
		t.Fatal("real publisher jq assertion rejected a conformant receipt")
	}
	inputCapture := func(value map[string]any, status string) {
		for _, raw := range value["checks"].([]any) {
			if check := raw.(map[string]any); check["id"] == "screen.input-capture-current-frame" {
				check["status"] = status
			}
		}
	}
	// The optional input-capture proof may be NOT-RUN (its setup is unavailable
	// on some reference images); the recorder then keeps image_status PASS.
	notRun := computerconformance.NewRecorder("reference", "docker", "linux/amd64", time.Unix(1, 0))
	for _, definition := range computerconformance.CheckCatalog {
		status, detail := computerconformance.StatusPass, "observed"
		if definition.Scope == computerconformance.ScopeProfile {
			status, detail = computerconformance.StatusNotRun, computerconformance.ContainerdProfileNotRun
		}
		if definition.ID == "screen.input-capture-current-frame" {
			status, detail = computerconformance.StatusNotRun, "probe setup unavailable"
		}
		if err := notRun.Record(definition.ID, status, detail); err != nil {
			t.Fatal(err)
		}
	}
	notRun.RecordReadiness(false, time.Second)
	notRun.RecordPersistence(true, true)
	notRun.RecordEdgeRecovery(true)
	notRunPayload, err := computerconformance.Marshal(notRun.Finish(time.Unix(2, 0)))
	if err != nil {
		t.Fatal(err)
	}
	var notRunReceipt map[string]any
	if err := json.Unmarshal(notRunPayload, &notRunReceipt); err != nil {
		t.Fatal(err)
	}
	notRunReceipt["digest"], notRunReceipt["elf_e_machine"] = "sha256:good", 62
	if !valid(notRunReceipt) {
		t.Fatal("real publisher jq assertion rejected a NOT-RUN input-capture proof")
	}
	for name, mutate := range map[string]func(map[string]any){
		"input capture failed":  func(value map[string]any) { inputCapture(value, "FAIL") },
		"input capture missing": func(value map[string]any) { inputCapture(value, "UNKNOWN") },
		"empty catalog":         func(value map[string]any) { value["checks"] = []any{} },
		"missing load-bearing cell": func(value map[string]any) {
			checks := value["checks"].([]any)
			filtered := checks[:0]
			for _, raw := range checks {
				if raw.(map[string]any)["id"] != "input.control-accepted" {
					filtered = append(filtered, raw)
				}
			}
			value["checks"] = filtered
		},
		"renamed catalog": func(value map[string]any) {
			for _, raw := range value["checks"].([]any) {
				raw.(map[string]any)["id"] = "renamed"
			}
		},
	} {
		t.Run("reject/"+name, func(t *testing.T) {
			payload, err := json.Marshal(conformant)
			if err != nil {
				t.Fatal(err)
			}
			var subject map[string]any
			if err := json.Unmarshal(payload, &subject); err != nil {
				t.Fatal(err)
			}
			mutate(subject)
			if valid(subject) {
				t.Fatal("real publisher jq assertion accepted invalid receipt")
			}
		})
	}
}

func TestWaylandFurniturePublisherRejectsUnearnedFields(t *testing.T) {
	_, imageBytes := readWorkflow(t, "../.github/workflows/acceptance-image.yml")
	match := regexp.MustCompile(`furniture_assertion='([^']+)'`).FindSubmatch(imageBytes)
	if len(match) != 2 {
		t.Fatal("publisher furniture_assertion was not found")
	}
	assertion := string(match[1])
	conformant := map[string]any{
		"gpu_device_absent": true, "native_wayvnc_websocket": true, "view_disable_input": true,
		"agent_states_observed":         []string{"idle", "working", "blocked", "done"},
		"self_reconfiguration_observed": true, "crash_briefing_observed": true,
		"mise_stubs_present": true, "license_manifest_present": true,
		"idle_rss_bytes": 1.0, "cold_start_seconds": 1.0,
	}
	valid := func(value map[string]any) bool {
		payload, err := json.Marshal(value)
		if err != nil {
			t.Fatal(err)
		}
		command := exec.Command("jq", "-e", assertion)
		command.Stdin = bytes.NewReader(payload)
		return command.Run() == nil
	}
	if !valid(conformant) {
		t.Fatal("publisher rejected observed furniture receipt")
	}
	for name, mutate := range map[string]func(map[string]any){
		"null cold start":           func(value map[string]any) { value["cold_start_seconds"] = nil },
		"literal license claim":     func(value map[string]any) { value["license_manifest_present"] = false },
		"missing input enforcement": func(value map[string]any) { delete(value, "view_disable_input") },
	} {
		t.Run(name, func(t *testing.T) {
			value := maps.Clone(conformant)
			mutate(value)
			if valid(value) {
				t.Fatal("publisher accepted unearned furniture evidence")
			}
		})
	}
}

func TestReferenceComputerRunsTwentyOneBrokenImagesThroughRealChecker(t *testing.T) {
	payload, err := os.ReadFile("../scripts/test-computer-image-runtime.sh")
	if err != nil {
		t.Fatal(err)
	}
	rows := regexp.MustCompile(`(?m)^run_mutation ([^ ]+) ([^ ]+) '([^']+)'$`).FindAllSubmatch(payload, -1)
	if len(rows) != 21 {
		t.Fatalf("real broken-image rows = %d, want 21", len(rows))
	}
	if bytes.Contains(payload, []byte(`if [[ $arch != amd64 ]]; then exit 0; fi`)) {
		t.Fatal("arm64 skips the broken-image matrix")
	}
	names, cells := map[string]bool{}, map[string]int{}
	for _, row := range rows {
		name, cell, detail := string(row[1]), string(row[2]), string(row[3])
		if names[name] {
			t.Fatalf("duplicate broken image %q", name)
		}
		cells[cell]++
		if cells[cell] > 1 && cell != "transport.plain-tcp-rejected" {
			t.Fatalf("duplicate owning cell %q", cell)
		}
		if detail == "" {
			t.Fatalf("broken image %q has no stable reason", name)
		}
		names[name] = true
	}
	if !names["plain-tcp-control"] || !names["plain-rfb-control"] || cells["transport.plain-tcp-rejected"] != 2 {
		t.Fatalf("plain transport fixtures = names %v cells %v", names, cells)
	}
}

func readWorkflow(t *testing.T, path string) (workflowContract, []byte) {
	t.Helper()
	payload, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var workflow workflowContract
	if err := yaml.Unmarshal(payload, &workflow); err != nil {
		t.Fatalf("parse %s: %v", path, err)
	}
	return workflow, payload
}

func marshalJob(t *testing.T, job workflowJob) string {
	t.Helper()
	payload, err := yaml.Marshal(job)
	if err != nil {
		t.Fatal(err)
	}
	return string(payload)
}

func stringSlice(t *testing.T, value any) []string {
	t.Helper()
	values, ok := value.([]any)
	if !ok {
		t.Fatalf("workflow needs has type %T", value)
	}
	result := make([]string, 0, len(values))
	for _, value := range values {
		text, ok := value.(string)
		if !ok {
			t.Fatalf("workflow need has type %T", value)
		}
		result = append(result, text)
	}
	return result
}

func workflowNeeds(t *testing.T, value any) []string {
	t.Helper()
	switch value := value.(type) {
	case nil:
		return nil
	case string:
		return []string{value}
	case []any:
		result := make([]string, 0, len(value))
		for _, need := range value {
			text, ok := need.(string)
			if !ok {
				t.Fatalf("workflow need has type %T", need)
			}
			result = append(result, text)
		}
		return result
	default:
		t.Fatalf("workflow needs has type %T", value)
		return nil
	}
}

func assertFileContains(t *testing.T, path string, values ...string) {
	t.Helper()
	payload, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, value := range values {
		if !strings.Contains(string(payload), value) {
			t.Fatalf("%s is missing %q", path, value)
		}
	}
}

func assertFileMatches(t *testing.T, path string, patterns ...string) {
	t.Helper()
	payload, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, pattern := range patterns {
		if !regexp.MustCompile(pattern).Match(payload) {
			t.Fatalf("%s does not match %q", path, pattern)
		}
	}
}

func assertFileNotContains(t *testing.T, path string, values ...string) {
	t.Helper()
	payload, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, value := range values {
		if strings.Contains(string(payload), value) {
			t.Fatalf("%s unexpectedly contains %q", path, value)
		}
	}
}

func TestComputerRootNetworkProofWorkflowContract(t *testing.T) {
	required := []string{"TestComputerDNSProxyForwardsLoopbackResolver", "TestComputerDNSProxyRejectsNonDNSPayload", "TestComputerNetworkUsesMountedResolverForLoopbackProxy", "TestComputerFirewallReconcilesOnEveryAttemptStart", "TestComputerFirewallObservationAndRepairRequireFirstJump"}
	validate := func(workflow workflowContract) bool {
		count := 0
		for _, job := range workflow.Jobs {
			for _, step := range job.Steps {
				if step.Name != "Prove Computer DNS and firewall repair in a root network namespace" {
					continue
				}
				count++
				if step.If != "runner.os == 'Linux'" || fmt.Sprint(step.Env["WEFTY_RUN_NETWORK_NAMESPACE_EGRESS_TEST"]) != "1" || !strings.Contains(step.Run, "sudo env") || !strings.Contains(step.Run, "./runner/ocihelper") {
					return false
				}
				expression := regexp.MustCompile(`-run '([^']+)'`).FindStringSubmatch(step.Run)
				if len(expression) != 2 {
					return false
				}
				selected, err := regexp.Compile(expression[1])
				if err != nil {
					return false
				}
				for _, name := range required {
					if !selected.MatchString(name) {
						return false
					}
				}
			}
		}
		return count == 1
	}
	for _, file := range []string{"../.github/workflows/service-acceptance-realtiming.yml", "../.github/workflows/service-acceptance-realtiming-scheduled.yml"} {
		workflow, payload := readWorkflow(t, file)
		if !validate(workflow) {
			t.Fatalf("missing executable Computer root proofs: %s", file)
		}
		for _, name := range required {
			var mutation workflowContract
			if err := yaml.Unmarshal(bytes.ReplaceAll(payload, []byte(name), []byte("RemovedProof")), &mutation); err != nil {
				t.Fatal(err)
			}
			if validate(mutation) {
				t.Fatalf("accepted removed %s in %s", name, file)
			}
		}
	}
}

func TestRealtimingSkipGuardPolicy(t *testing.T) {
	const event = "github.event_name == 'pull_request'"
	for _, tc := range []struct {
		name, source, child string
		bridge              string
		wantError           bool
	}{
		{name: "renamed direct", source: event, wantError: true},
		{name: "path direct", source: "contains(github.event.head_commit.message, 'paths')", wantError: true},
		{name: "OS transitive through always", source: "runner.os == 'Linux'", bridge: "always()", wantError: true},
		{name: "transitive through same condition", source: event, bridge: event, wantError: true},
		{name: "same", source: event, child: event},
		{name: "parentheses wrappers", source: "${{ (" + event + ") }}", child: " (( github.event_name  ==  'pull_request' )) "},
		{name: "stricter", source: event, child: "vars.paths == 'true' && (" + event + ")"},
		{name: "same OR", source: event + " || vars.paths", child: "(" + event + " || vars.paths) && vars.extra"},
		{name: "opposite", source: event, child: "github.event_name != 'pull_request'", wantError: true},
		{name: "OR escape", source: event, child: event + " || vars.paths", wantError: true},
		{name: "negated", source: event, child: "!(" + event + ")", wantError: true},
		{name: "quoted guard decoy", source: event, child: "vars.note == 'github.event_name == ''pull_request'''", wantError: true},
		{name: "quoted status decoy", source: event, child: "vars.note == 'always() !cancelled()'", wantError: true},
		{name: "partial conjunction", source: event + " && vars.paths", child: event, wantError: true},
		{name: "mixed source", source: "!cancelled() && " + event, wantError: true},
		{name: "always", source: event, child: "always()"},
		{name: "not cancelled", source: event, child: "!cancelled() && vars.paths"},
		{name: "success is not tolerance", source: event, child: "success()", wantError: true},
		{name: "failure is not tolerance", source: event, child: "failure()", wantError: true},
		{name: "cancelled is not tolerance", source: event, child: "cancelled()", wantError: true},
		{name: "not always", source: event, child: "!always()", wantError: true},
		{name: "contradictory status", source: event, child: "!cancelled() && success()", wantError: true},
		{name: "status OR escape", source: event, child: "!cancelled() || vars.paths", wantError: true},
		{name: "malformed", source: event, child: "always() && (", wantError: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			jobs := map[string]workflowJob{"conditional": {If: tc.source}, "child": {Needs: "conditional", If: tc.child}}
			if tc.bridge != "" {
				jobs["bridge"] = workflowJob{Needs: "conditional", If: tc.bridge}
				jobs["child"] = workflowJob{Needs: []any{"bridge"}, If: tc.child}
			}
			err := validateSkipGuards(t, jobs)
			if (err != nil) != tc.wantError {
				t.Fatalf("guard policy error = %v, wantError=%t", err, tc.wantError)
			}
		})
	}
	t.Run("original source same condition", func(t *testing.T) {
		jobs := map[string]workflowJob{"build-pr-artifacts": {If: event}, "child": {Needs: "build-pr-artifacts", If: event}}
		if err := validateSkipGuards(t, jobs); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("mixed source same condition", func(t *testing.T) {
		jobs := map[string]workflowJob{"source": {If: "!cancelled() && " + event}, "child": {Needs: "source", If: event}}
		if err := validateSkipGuards(t, jobs); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("every ancestor independently", func(t *testing.T) {
		jobs := map[string]workflowJob{"event": {If: event}, "paths": {If: "vars.paths"}, "child": {Needs: []any{"event", "paths"}, If: event}}
		if err := validateSkipGuards(t, jobs); err == nil {
			t.Fatal("accepted child pinned to only one ancestor")
		}
	})
	t.Run("unconditional and independent", func(t *testing.T) {
		if err := validateSkipGuards(t, map[string]workflowJob{"root": {}, "child": {Needs: "root"}, "independent": {If: event}}); err != nil {
			t.Fatal(err)
		}
	})
}

func TestRealtimingResolverAndDiagnosticContract(t *testing.T) {
	for _, path := range []string{"../.github/workflows/service-acceptance-realtiming.yml", "../.github/workflows/service-acceptance-realtiming-scheduled.yml"} {
		workflow, _ := readWorkflow(t, path)
		for _, name := range []string{"service-acceptance-realtiming", "fabric-machine-identity", "fabric-person-identity"} {
			t.Run(path+"/"+name, func(t *testing.T) {
				guard := workflow.Jobs[name].If
				if err := validateResolverConsumer(guard); err != nil {
					t.Fatal(err)
				}
				const success = "needs.resolve-published-artifact.result == 'success'"
				for _, mutation := range []string{"true", "needs.resolve-published-artifact.result != 'failure'", "(" + success + " || vars.escape)", "vars.decoy == 'needs.resolve-published-artifact.result == ''success'''"} {
					changed := strings.Replace(guard, success, mutation, 1)
					if changed == guard || validateResolverConsumer(changed) == nil {
						t.Fatalf("accepted resolver prerequisite mutation: %s", changed)
					}
				}
				node, err := parseWorkflowGuard(guard)
				if err != nil {
					t.Fatal(err)
				}
				for _, result := range []string{"success", "failure", "cancelled", "skipped"} {
					for _, available := range []string{"true", "false"} {
						for _, cancelled := range []bool{false, true} {
							values := map[string]any{
								"needs.resolve-published-artifact.result":            result,
								"needs.resolve-published-artifact.outputs.available": available,
								"cancelled()":       cancelled,
								"github.event_name": "workflow_run", "github.event.workflow_run.event": "push", "github.event.workflow_run.head_branch": "main",
								"github.ref": "refs/heads/main", "vars.TSNET_SMOKE_REQUIRED": "true", "vars.TSNET_CI_TESTER_REQUIRED": "true",
							}
							if strings.Contains(path, "-scheduled") {
								values["github.event_name"] = "schedule"
							}
							got := evaluateGuardFixture(t, node, values)
							want := result == "success" && available == "true" && !cancelled
							if got != want {
								t.Fatalf("resolver=%s available=%s cancelled=%t: guard=%v want=%t", result, available, cancelled, got, want)
							}
						}
					}
				}
			})
		}
		t.Run(path+"/diagnostic", func(t *testing.T) {
			job := workflow.Jobs["realtiming-result"]
			step, err := realtimingDiagnosticStep(job)
			if err != nil {
				t.Fatal(err)
			}
			for _, mutation := range []string{"missing always", "decoy always", "duplicate", "wrong env", "missing status", "assert before status", "comment decoy", "status after assertion"} {
				mutated := job
				mutated.Steps = append([]workflowStep(nil), job.Steps...)
				for i, candidate := range mutated.Steps {
					if candidate.Name != step.Name {
						continue
					}
					switch mutation {
					case "missing always":
						candidate.If = ""
					case "decoy always":
						candidate.If = ""
						mutated.Steps = append(mutated.Steps, workflowStep{Name: "Decoy", If: "always()"})
					case "duplicate":
						mutated.Steps = append(mutated.Steps, candidate)
					case "wrong env":
						candidate.Env = maps.Clone(candidate.Env)
						candidate.Env["RESOLVE_RESULT"] = "success"
					case "missing status":
						candidate.Run = strings.Replace(candidate.Run, "artifact-available=$ARTIFACT_AVAILABLE", "removed", 1)
					case "assert before status":
						candidate.Run = "test false = true\n" + candidate.Run
					case "comment decoy":
						candidate.Run = "# " + candidate.Run
					case "status after assertion":
						candidate.Run = "set -eu\ntest \"$RESOLVE_RESULT\" = success\n" + strings.TrimPrefix(candidate.Run, "set -eu\n")
					}
					mutated.Steps[i] = candidate
					break
				}
				if _, err := realtimingDiagnosticStep(mutated); err == nil {
					t.Fatalf("accepted diagnostic mutation %s", mutation)
				}
			}
		})
	}
}

func TestRealtimingDiagnosticShellFailures(t *testing.T) {
	// This executes the actual assertion shell locally. The always() scheduling
	// guarantee is structural above; post-change hosted main runs remain separate.
	for _, path := range []string{"../.github/workflows/service-acceptance-realtiming.yml", "../.github/workflows/service-acceptance-realtiming-scheduled.yml"} {
		workflow, _ := readWorkflow(t, path)
		step, err := realtimingDiagnosticStep(workflow.Jobs["realtiming-result"])
		if err != nil {
			t.Fatal(err)
		}
		for _, tc := range []struct{ name, resolve, available, matrix string }{
			{"typed skip", "success", "false", "skipped"},
			{"resolver failed after output", "failure", "true", "skipped"},
			{"missing receipt after download failure", "success", "true", "success"},
		} {
			t.Run(path+"/"+tc.name, func(t *testing.T) {
				script := strings.ReplaceAll(step.Run, "${{ needs.resolve-published-artifact.outputs.candidate-sha }}", strings.Repeat("a", 40))
				script = strings.ReplaceAll(script, "${{ inputs.mutation_row != 'none' && inputs.mutation_row || '' }}", "")
				command := exec.Command("bash", "-c", script)
				command.Dir = ".."
				command.Env = append(os.Environ(), "RUNNER_TEMP="+t.TempDir(), "RESOLVE_RESULT="+tc.resolve, "ARTIFACT_AVAILABLE="+tc.available, "REALTIMING_RESULT="+tc.matrix,
					"TRUST_DOMAIN=trusted", "MACHINE_RESULT=skipped", "PERSON_RESULT=skipped", "MACHINE_ARMED=false", "PERSON_ARMED=false", "WEFTY_REALTIME_EVIDENCE_SOURCE=published-artifact")
				output, err := command.CombinedOutput()
				var exit *exec.ExitError
				if !errors.As(err, &exit) || exit.ExitCode() != 1 {
					t.Fatalf("wanted fail-closed exit 1, got %v\n%s", err, output)
				}
				want := "resolve-published-artifact=" + tc.resolve + "\nartifact-available=" + tc.available + "\nservice-acceptance-realtiming=" + tc.matrix + "\n"
				if string(output) != want {
					t.Fatalf("diagnostic output=%q, want %q", output, want)
				}
				t.Logf("local extracted shell exit=%d\n%s", exit.ExitCode(), output)
			})
		}
	}
}

// TestAcceptanceImageUserVariantsArePublishedAndStayDerivedFromTheEchoImage
// holds the two image-user variants of the echo service to the same bar as the
// echo image itself. The Mac/Lima service-data row needs a numeric and a named
// image user and can only import what this workflow publishes; before they were
// published they were built inline in /tmp by the Linux realtiming lane and
// existed nowhere else, which is what left the row unrunnable.
func TestAcceptanceImageUserVariantsArePublishedAndStayDerivedFromTheEchoImage(t *testing.T) {
	echo, err := os.ReadFile("../examples/oci-echo-service/Dockerfile")
	if err != nil {
		t.Fatal(err)
	}
	variants, err := os.ReadFile("../examples/oci-echo-service/Dockerfile.service-users")
	if err != nil {
		t.Fatal(err)
	}
	// A variant built from a different toolchain or base root would no longer
	// differ from the echo image only in its user, and the row would be
	// comparing service data across two unrelated programs.
	for _, line := range strings.Split(string(echo), "\n") {
		if !strings.HasPrefix(line, "ARG GO_IMAGE=") && !strings.HasPrefix(line, "ARG BUSYBOX_IMAGE=") && !strings.HasPrefix(line, "# syntax=") {
			continue
		}
		if !strings.Contains(string(variants), line) {
			t.Fatalf("image-user variants do not pin the echo image's %q", line)
		}
	}
	buildStage := func(payload []byte) string {
		text := string(payload)
		start := strings.Index(text, "FROM --platform=$BUILDPLATFORM ${GO_IMAGE} AS build")
		if start < 0 {
			t.Fatal("Dockerfile has no pinned cross build stage")
		}
		rest := text[start:]
		end := strings.Index(rest, "FROM ${BUSYBOX_IMAGE}")
		if end < 0 {
			t.Fatal("Dockerfile has no pinned runtime root")
		}
		return strings.TrimSpace(rest[:end])
	}
	if buildStage(echo) != buildStage(variants) {
		t.Fatal("image-user variants build the echo program differently from the echo image")
	}
	for _, required := range []string{
		"FROM service AS numeric", "USER 13001:13002",
		"FROM service AS named", "wefty:x:12001:12002:", "wefty:x:12002:", "USER wefty:wefty",
	} {
		if !strings.Contains(string(variants), required) {
			t.Fatalf("image-user variants are missing %q", required)
		}
	}

	image, _ := readWorkflow(t, "../.github/workflows/acceptance-image.yml")
	prBuild, _ := readWorkflow(t, "../.github/workflows/acceptance-image-build.yml")
	// The PR-callable lane runs the same build and the same id/health-check
	// proof without publishing, so a broken variant Dockerfile fails the pull
	// request rather than the next push to main.
	variantSteps := map[string]string{}
	for name, workflow := range map[string]workflowContract{"publisher": image, "required": prBuild} {
		for _, step := range workflow.Jobs["reproducible-platform-build"].Steps {
			if step.Name == "Build and execute the image-user service variants" {
				variantSteps[name] = step.Run
			}
		}
	}
	if len(variantSteps) != 2 {
		t.Fatalf("image-user variant build is present in %d of the two image lanes", len(variantSteps))
	}
	for name, build := range variantSteps {
		for _, required := range []string{
			"examples/oci-echo-service/Dockerfile.service-users",
			"--target \"$variant\"",
			"test \"$observed_owner\" = \"$owner\"",
			"${ARCH}-user-${variant}.oci.tar",
			"/healthz",
		} {
			if !strings.Contains(build, required) {
				t.Fatalf("%s image-user variant build does not %q", name, required)
			}
		}
		for _, owner := range []string{"13001:13002", "12001:12002"} {
			if !strings.Contains(build, owner) {
				t.Fatalf("%s image-user variant build does not execute owner %s", name, owner)
			}
		}
	}
	// Only the candidate-commit variable legitimately differs between the two
	// lanes; anything else drifting means one lane stopped proving what the
	// other publishes.
	if strings.ReplaceAll(variantSteps["publisher"], "${GITHUB_SHA}", "${CANDIDATE_SHA}") != variantSteps["required"] {
		t.Fatal("the PR-callable image-user variant build drifted from the published one")
	}
	if strings.Contains(marshalJob(t, prBuild.Jobs["reproducible-platform-build"]), "crane\" push") {
		t.Fatal("the PR-callable image lane must not publish the image-user variants")
	}
	publish := marshalJob(t, image.Jobs["publish"])
	for _, required := range []string{
		"${GITHUB_SHA}-user-${variant}",
		"wefty-echo-service-user-${variant}.oci.tar",
		"acceptance-image-user-${variant}-index-digest.txt",
		"service_user_variants",
		// Each exported variant archive must name itself with its own
		// published tag. Shipping them all under crane's digest-only pull
		// reference is what made offline import reject them (#418).
		"archive_reference=\"$IMAGE_NAME:${GITHUB_SHA}-user-${variant}\"",
		// The echo image itself is exported the same way, so the published
		// artifact set carries three distinct import names.
		"archive_reference=\"$IMAGE_NAME:$GITHUB_SHA\"",
		"org.opencontainers.image.ref.name",
	} {
		if !strings.Contains(publish, required) {
			t.Fatalf("publisher does not promote the image-user variants with %q", required)
		}
	}
	if strings.Contains(publish, "docker buildx") {
		t.Fatal("publisher re-solves the image-user variants instead of promoting executed archives")
	}
}

// TestGoVersionPinsMoveWithGoMod keeps every Go pin on the version go.mod
// names. CI reads go.mod through go-version-file, but the echo images' golang
// root is pinned by digest and sets GOTOOLCHAIN=local, so a go.mod bump that
// leaves the root behind fails the image build only in a Docker lane. The
// digest cannot be resolved offline; the version label above it can, and a
// bump moves the two together (CONTRIBUTING.md).
func TestGoVersionPinsMoveWithGoMod(t *testing.T) {
	goMod, err := os.ReadFile("../go.mod")
	if err != nil {
		t.Fatal(err)
	}
	directive := regexp.MustCompile(`(?m)^go (\S+)$`).FindSubmatch(goMod)
	if directive == nil {
		t.Fatal("go.mod has no go directive")
	}
	pin := fmt.Sprintf("# golang:%s-alpine multi-platform index\nARG GO_IMAGE=docker.io/library/golang@sha256:", directive[1])
	assertFileContains(t, "../examples/oci-echo-service/Dockerfile", pin)
	assertFileContains(t, "../examples/oci-echo-service/Dockerfile.service-users", pin)

	// A literal go-version in one workflow would be a pin the CONTRIBUTING.md
	// search does not find, so every setup-go step reads go.mod.
	entries, err := os.ReadDir("../.github/workflows")
	if err != nil {
		t.Fatal(err)
	}
	setups := 0
	for _, entry := range entries {
		if !strings.HasSuffix(entry.Name(), ".yml") && !strings.HasSuffix(entry.Name(), ".yaml") {
			continue
		}
		workflow, _ := readWorkflow(t, "../.github/workflows/"+entry.Name())
		for jobName, job := range workflow.Jobs {
			for _, step := range job.Steps {
				if !strings.HasPrefix(step.Uses, "actions/setup-go@") {
					continue
				}
				setups++
				if step.With["go-version-file"] != "go.mod" || step.With["go-version"] != nil {
					t.Fatalf("%s job %s setup-go with = %#v, want go-version-file: go.mod and no go-version", entry.Name(), jobName, step.With)
				}
			}
		}
	}
	if setups == 0 {
		t.Fatal("found no setup-go step to check")
	}
}

func TestOCIHelperSeatRefusalDetailsMatchContract(t *testing.T) {
	source := string(mustReadFile(t, "../runner/ocihelper/computer_seats.go"))
	pattern := regexp.MustCompile(`(?m)^\s+SeatRefusal\w+\s+SeatOperationRefusalReason = "([a-z_]+)"$`)
	var implemented []string
	for _, match := range pattern.FindAllStringSubmatch(source, -1) {
		implemented = append(implemented, match[1])
	}
	if len(implemented) == 0 {
		t.Fatal("missing implemented Seat refusal detail vocabulary")
	}
	document := string(mustReadFile(t, "../docs/contracts/oci-helper-protocol.md"))
	start := strings.Index(document, "The closed Seat refusal detail vocabulary is ")
	if start < 0 {
		t.Fatal("missing closed Seat refusal detail vocabulary")
	}
	end := strings.Index(document[start:], ".\n")
	if end < 0 {
		t.Fatal("unterminated Seat refusal detail vocabulary")
	}
	var published []string
	for _, match := range regexp.MustCompile("`([a-z_]+)`").FindAllStringSubmatch(document[start:start+end], -1) {
		published = append(published, match[1])
	}
	if !slices.Equal(implemented, published) {
		t.Fatalf("Seat refusal details: implementation=%v contract=%v", implemented, published)
	}
}

// The matrix gate binds linux_evidence.commit to the candidate, and the
// assembler reads that commit only from provenance-receipt.json. A lane that
// runs the tests without writing the receipt is red whatever the tests do: the
// scheduled lane was, every week from 2026-09-14 (#1414).
func TestRealtimingLanesWriteTheProvenanceTheGateBinds(t *testing.T) {
	const receipt = `> "$WEFTY_REALTIME_EVIDENCE_DIR/provenance-receipt.json"`
	gates := map[string]string{
		"../.github/workflows/service-acceptance-realtiming.yml":           "Fail closed unless the artifact lane executed and passed",
		"../.github/workflows/service-acceptance-realtiming-scheduled.yml": "Fail closed unless the published lane executed and passed",
	}
	for path, gateName := range gates {
		workflow, _ := readWorkflow(t, path)
		run := ""
		exported := false
		for _, step := range workflow.Jobs["service-acceptance-realtiming"].Steps {
			if step.Name == "Run service acceptance at production timings" {
				run = step.Run
			}
			if strings.Contains(step.Run, `ARTIFACT_RUN_ID=%s`) && strings.Contains(step.Run, `"$GITHUB_ENV"`) {
				exported = true
			}
		}
		for _, required := range []string{receipt, `--arg commit "$CANDIDATE_SHA"`, `--arg artifact_run_id "$ARTIFACT_RUN_ID"`, `commit:$commit`} {
			if !strings.Contains(run, required) {
				t.Errorf("%s: the evidence step does not write the provenance receipt (%q missing)", path, required)
			}
		}
		if !exported {
			t.Errorf("%s: no step exports ARTIFACT_RUN_ID for the provenance receipt", path)
		}
		gate := ""
		for _, step := range workflow.Jobs["realtiming-result"].Steps {
			if step.Name == gateName {
				gate = step.Run
			}
		}
		for _, variant := range []string{"xfce", "wayland"} {
			if !strings.Contains(gate, "linux-computer-receipt-"+variant+"/provenance-receipt.json") {
				t.Errorf("%s: the gate does not check the %s provenance receipt", path, variant)
			}
		}
	}
}

func TestReferenceSurfaceProbeIsExplicitInBothReferenceLanes(t *testing.T) {
	for _, name := range []string{"acceptance-image.yml", "acceptance-image-build.yml"} {
		_, workflow := readWorkflow(t, "../.github/workflows/"+name)
		if !strings.Contains(string(workflow), `--edge-process-pattern "$EDGE_PROCESS_PATTERN" --reference-surface-probe`) {
			t.Fatalf("%s does not explicitly enable the reference surface", name)
		}
		if !strings.Contains(string(workflow), `select(.id == "screen.input-capture-current-frame" and (.status == "PASS" or .status == "NOT-RUN"))`) {
			t.Fatalf("%s does not assert the input-capture proof", name)
		}
		if !strings.Contains(string(workflow), `jq -r '.checks[] | select(.id == "screen.input-capture-current-frame")`) {
			t.Fatalf("%s does not print the input-capture detail", name)
		}
	}
	assertFileContains(t, "../scripts/test-computer-image-runtime.sh", `--reference-surface-probe) reference_surface_args=(--reference-surface-probe)`, `"${reference_surface_args[@]}"`)
	assertFileContains(t, "../cmd/wefty-computer-conformance/main.go", `flags.BoolVar(&config.ReferenceSurfaceProbe, "reference-surface-probe", false`)
	assertFileContains(t, "../docs/guides/computer-images.md", "--reference-surface-probe", "screen.input-capture-current-frame", "NOT-RUN")
}

// The workflow comes from the merge ref, but these jobs execute the PR head.
// Keep the skew check inline so it cannot itself come from an older PR head.
func TestAcceptanceImageInterfaceGuardContract(t *testing.T) {
	workflow, _ := readWorkflow(t, "../.github/workflows/acceptance-image-build.yml")
	paths := strings.Fields(workflow.Env["IMAGE_TEST_INTERFACE_PATHS"])
	if !slices.Contains(paths, "cmd/wefty-computer-conformance") || slices.Contains(paths, "scripts/download-crane-modules.sh") {
		t.Fatalf("interface paths must cover the checker and exclude the staged crane helper: %v", paths)
	}
	dependencies := exec.Command("go", "list", "-deps", "-f", "{{if not .Standard}}{{.ImportPath}}{{end}}", "./cmd/wefty-computer-conformance")
	dependencies.Dir = ".."
	output, err := dependencies.CombinedOutput()
	if err != nil {
		t.Fatalf("list runtime checker dependencies: %v\n%s", err, output)
	}
	for _, importPath := range strings.Fields(string(output)) {
		directory, inModule := strings.CutPrefix(importPath, "github.com/Derek-X-Wang/wefty/")
		if directory == "contract" {
			continue // Shared constants that churn for unrelated work; a change there also needs a new image.
		}
		if inModule && !slices.ContainsFunc(paths, func(path string) bool {
			return directory == path || strings.HasPrefix(directory, path+"/")
		}) {
			t.Errorf("runtime checker package %s is missing from interface paths", directory)
		}
	}

	scriptPath := regexp.MustCompile(`scripts/[a-zA-Z0-9_./-]+`)
	// The runtime wrapper and cache launcher also execute candidate helpers.
	for _, path := range paths {
		if !strings.HasPrefix(path, "scripts/") {
			continue
		}
		for _, dependency := range scriptPath.FindAllString(string(mustReadFile(t, "../"+path)), -1) {
			if !slices.Contains(paths, dependency) {
				t.Errorf("candidate script %s calls %s, which is missing from interface paths", path, dependency)
			}
		}
	}
	guards := 0
	var guardRun string
	for name, job := range workflow.Jobs {
		candidate, guard, firstCommand := -1, -1, len(job.Steps)
		for i, step := range job.Steps {
			if strings.HasPrefix(step.Uses, "actions/checkout@") && step.With["ref"] == "${{ inputs.candidate_sha || github.sha }}" {
				candidate = i
			}
			if step.Name == "Check candidate image test interface is current" {
				if guard != -1 || step.If != "" || step.Env["WORKFLOW_SHA"] != "${{ github.workflow_sha }}" || step.Env["WORKFLOW_REPOSITORY_URL"] != "${{ github.server_url }}/${{ github.repository }}" {
					t.Fatalf("%s: require one unconditional guard using workflow repository/revision", name)
				}
				guard = i
				if guardRun != "" && guardRun != step.Run {
					t.Fatalf("%s: inline guard differs between jobs", name)
				}
				guardRun = step.Run
			}
			for _, path := range scriptPath.FindAllString(step.Run, -1) {
				if path == "scripts/download-crane-modules.sh" {
					continue // Staged from workflow_sha, covered by the crane contract.
				}
				if !slices.Contains(paths, path) {
					t.Errorf("%s: candidate script %s is missing from interface paths", name, path)
				}
				firstCommand = min(firstCommand, i)
			}
			if strings.Contains(step.Run, "go build") {
				firstCommand = min(firstCommand, i)
			}
		}
		if firstCommand == len(job.Steps) {
			continue
		}
		if candidate < 0 || guard != candidate+1 || guard >= firstCommand {
			t.Fatalf("%s: require candidate checkout, immediate guard, then candidate commands", name)
		}
		guards++
	}
	if guards != 3 {
		t.Fatalf("guard covers %d candidate jobs, want 3", guards)
	}
	for _, required := range []string{
		`this PR is behind $behind; merge main into the branch, then rerun`,
		`::error::could not fetch or compare image test interface history`,
		`--filter=blob:none --unshallow origin "$CANDIDATE_SHA"`,
		`--filter=blob:none "$WORKFLOW_REPOSITORY_URL" "$WORKFLOW_SHA"`,
		`read -r -a interface_paths <<< "$IMAGE_TEST_INTERFACE_PATHS"`,
		`git rev-list --no-merges --max-count=1 "$CANDIDATE_SHA..$WORKFLOW_SHA" -- "${interface_paths[@]}" ':(exclude)*_test.go' ':(exclude)*/testdata/*'`,
	} {
		if !strings.Contains(guardRun, required) {
			t.Fatalf("inline interface guard is missing %q", required)
		}
	}
}

func TestAcceptanceImageInterfaceGuardShell(t *testing.T) {
	workflow, _ := readWorkflow(t, "../.github/workflows/acceptance-image-build.yml")
	var script string
	for _, step := range workflow.Jobs["reference-computer-platform-build"].Steps {
		if step.Name == "Check candidate image test interface is current" {
			script = step.Run
		}
	}
	if script == "" {
		t.Fatal("missing inline guard")
	}
	repo := t.TempDir()
	git := func(dir string, args ...string) string {
		t.Helper()
		cmd := exec.Command("git", args...)
		cmd.Dir = dir
		cmd.Env = append(os.Environ(), "GIT_AUTHOR_NAME=Guard Test", "GIT_AUTHOR_EMAIL=guard@example.invalid", "GIT_COMMITTER_NAME=Guard Test", "GIT_COMMITTER_EMAIL=guard@example.invalid", "GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL=/dev/null")
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, out)
		}
		return strings.TrimSpace(string(out))
	}
	commit := func(content string) string {
		t.Helper()
		if err := os.WriteFile(filepath.Join(repo, "interface.sh"), []byte(content), 0600); err != nil {
			t.Fatal(err)
		}
		git(repo, "add", ".")
		git(repo, "commit", "-qm", content)
		return git(repo, "rev-parse", "HEAD")
	}
	git(repo, "init", "-q")
	git(repo, "config", "uploadpack.allowFilter", "true")
	base := commit("base")
	commit("first interface change")
	current := commit("latest interface change")
	git(repo, "checkout", "-qb", "old-pr", base)
	oldPR := commit("PR changed the same script but is still behind")
	git(repo, "checkout", "-qb", "current-pr", current)
	currentPR := commit("PR changed the script after merging main")
	git(repo, "checkout", "-qb", "merge-pr", base)
	if err := os.WriteFile(filepath.Join(repo, "pr-interface.sh"), []byte("PR interface change"), 0600); err != nil {
		t.Fatal(err)
	}
	mergePR := commit("base") // Leave main's interface path unchanged on the PR.
	git(repo, "checkout", "-qb", "workflow-merge", current)
	git(repo, "merge", "-q", "--no-ff", "-m", "synthetic PR merge", mergePR)
	workflowMerge := git(repo, "rev-parse", "HEAD")
	git(repo, "checkout", "-qb", "workflow-current-merge", current)
	git(repo, "merge", "-q", "--no-ff", "-m", "synthetic current PR merge", currentPR)
	workflowCurrentMerge := git(repo, "rev-parse", "HEAD")
	git(repo, "checkout", "-qb", "test-only", current)
	if err := os.MkdirAll(filepath.Join(repo, "checker", "testdata"), 0700); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"checker/probe_test.go", "checker/testdata/receipt.json"} {
		if err := os.WriteFile(filepath.Join(repo, name), []byte("test only"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	git(repo, "add", ".")
	git(repo, "commit", "-qm", "main changed only checker tests")
	testOnly := git(repo, "rev-parse", "HEAD")
	fork := filepath.Join(t.TempDir(), "fork.git")
	git(repo, "clone", "-q", "--bare", repo, fork)
	git(fork, "config", "uploadpack.allowFilter", "true")
	for _, tc := range []struct {
		name, candidate, workflow string
		fail                      bool
	}{
		{"behind", base, current, true},
		{"behind with own script change", oldPR, current, true},
		{"up to date", current, current, false},
		{"PR changed script", currentPR, current, false},
		{"both sides changed listed paths", mergePR, workflowMerge, true},
		{"current PR with merge workflow", currentPR, workflowCurrentMerge, false},
		{"main changed only tests", current, testOnly, false},
		{"fetch failure", base, strings.Repeat("f", 40), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			checkout := filepath.Join(t.TempDir(), "candidate")
			git(repo, "clone", "-q", "--no-checkout", "--depth=1", "--branch", "old-pr", "file://"+fork, checkout)
			// Fetch the selected head shallowly, just like actions/checkout.
			git(checkout, "fetch", "-q", "--depth=1", "origin", tc.candidate)
			git(checkout, "checkout", "-q", tc.candidate)
			cmd := exec.Command("bash", "-c", script)
			cmd.Dir = checkout
			cmd.Env = append(os.Environ(), "CANDIDATE_SHA="+tc.candidate, "WORKFLOW_SHA="+tc.workflow, "WORKFLOW_REPOSITORY_URL=file://"+repo, "IMAGE_TEST_INTERFACE_PATHS=interface.sh pr-interface.sh checker")
			out, err := cmd.CombinedOutput()
			if (err != nil) != tc.fail {
				t.Fatalf("guard error=%v, want failure=%t\n%s", err, tc.fail, out)
			}
			if tc.fail {
				want := "::error::this PR is behind " + current + "; merge main into the branch, then rerun"
				if tc.name == "fetch failure" {
					want = "::error::could not fetch or compare image test interface history"
				}
				if !strings.Contains(string(out), want) {
					t.Fatalf("guard lacks %q:\n%s", want, out)
				}
			}
			t.Logf("guard failure=%t\n%s", err != nil, out)
		})
	}
}
