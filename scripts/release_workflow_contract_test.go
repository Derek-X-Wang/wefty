package scripts

import (
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/Derek-X-Wang/wefty/internal/releaseverify"
	"gopkg.in/yaml.v3"
)

type releaseWorkflowDoc struct {
	Name        string            `yaml:"name"`
	On          any               `yaml:"on"`
	Permissions map[string]string `yaml:"permissions"`
	Concurrency struct {
		Group            string `yaml:"group"`
		CancelInProgress *bool  `yaml:"cancel-in-progress"`
	} `yaml:"concurrency"`
	Jobs map[string]struct {
		Needs       any               `yaml:"needs"`
		Environment string            `yaml:"environment"`
		Permissions map[string]string `yaml:"permissions"`
		RunsOn      string            `yaml:"runs-on"`
		Steps       []struct {
			Name string         `yaml:"name"`
			Uses string         `yaml:"uses"`
			With map[string]any `yaml:"with"`
			Run  string         `yaml:"run"`
		} `yaml:"steps"`
	} `yaml:"jobs"`
}

func TestReleaseWorkflowValidateIsReadOnlyAndSecretless(t *testing.T) {
	path := "../.github/workflows/release-validate.yml"
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	text := string(raw)

	// Zero secrets, zero environments, zero release writes, zero privileged triggers,
	// and zero deferred installer/download/loopback hooks in the offline-only cut.
	for _, forbidden := range []string{
		"secrets.",
		"gh release",
		"contents: write",
		"packages: write",
		"attestations: write",
		"id-token: write",
		"pull_request_target",
		"release-publish",
		"release-macos-signing",
		"APPLE_DEVELOPER_ID",
		"RELEASE_SIGNING",
		"install.sh",
		"test-install-release.sh",
		"--install-template",
		"verify-native",
		"--verify-all-targets",
		"$out_dir/test-allowed-signers",
		`tag="v0.0.0-test.${short_sha}"`,
	} {
		if strings.Contains(text, forbidden) {
			t.Errorf("%s must not contain %q", path, forbidden)
		}
	}

	// Offline-only PR CI must run two independent real builds per target across all
	// four Unix targets, prove reproducibility, assemble & verify offline with
	// negative controls, and independently validate SHA256SUMS + OpenSSH ssh-keygen.
	for _, required := range []string{
		"linux/amd64",
		"linux/arm64",
		"darwin/arm64",
		"darwin/amd64",
		"build-target",
		"gocache-1",
		"gocache-2",
		"cmp -s",
		"--check-native-version",
		"--require-full-matrix",
		"--verify-negative-controls",
		"sha256sum -c SHA256SUMS",
		"ssh-keygen -Y verify",
		`tag="v0.0.0-test.g${short_sha}"`,
	} {
		if !strings.Contains(text, required) {
			t.Errorf("%s must exercise %q", path, required)
		}
	}

	var doc releaseWorkflowDoc
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	if len(doc.Permissions) != 1 || doc.Permissions["contents"] != "read" {
		t.Fatalf("%s top-level permissions = %#v, want strictly contents: read", path, doc.Permissions)
	}
	onMap, ok := doc.On.(map[string]any)
	if !ok {
		t.Fatalf("%s on trigger must be a map", path)
	}
	if pushCfg, ok := onMap["push"].(map[string]any); ok {
		if _, hasTags := pushCfg["tags"]; hasTags {
			t.Errorf("%s must not trigger on git tags", path)
		}
	}
	if _, hasDispatch := onMap["workflow_dispatch"]; hasDispatch {
		t.Errorf("%s should trigger only on pull_request and push to main", path)
	}

	// Both build and assemble/verify jobs must construct the exact same
	// explicitly alphanumeric synthetic tag so 12-digit all-numeric SHA prefixes
	// never collide with bounded numeric SemVer limits and archive names match.
	const wantSyntheticTag = `tag="v0.0.0-test.g${short_sha}"`
	for _, jobName := range []string{"release-matrix-build", "release-matrix-assemble-verify"} {
		job, ok := doc.Jobs[jobName]
		if !ok {
			t.Fatalf("%s missing required job %s", path, jobName)
		}
		foundTag := false
		for _, step := range job.Steps {
			if strings.Contains(step.Run, wantSyntheticTag) {
				foundTag = true
				break
			}
		}
		if !foundTag {
			t.Errorf("%s job %s must construct synthetic tag with %s", path, jobName, wantSyntheticTag)
		}
	}

	shaPinRe := regexp.MustCompile(`^[\w./-]+@[0-9a-f]{40}$`)
	for jobName, job := range doc.Jobs {
		if job.Environment != "" {
			t.Errorf("%s job %s must not reference an environment (%q)", path, jobName, job.Environment)
		}
		for perm, val := range job.Permissions {
			if val != "read" {
				t.Errorf("%s job %s permission %s=%q must be read-only", path, jobName, perm, val)
			}
		}
		for _, step := range job.Steps {
			if step.Uses != "" {
				if !shaPinRe.MatchString(step.Uses) {
					t.Errorf("%s job %s uses %q is not 40-hex SHA-pinned", path, jobName, step.Uses)
				}
				if strings.HasPrefix(step.Uses, "actions/checkout@") {
					if step.With["persist-credentials"] != false {
						t.Errorf("%s job %s checkout must set persist-credentials: false", path, jobName)
					}
				}
				if strings.HasPrefix(step.Uses, "actions/setup-go@") {
					if step.With["go-version-file"] != "go.mod" || step.With["go-version"] != nil {
						t.Errorf("%s job %s setup-go must use go-version-file: go.mod", path, jobName)
					}
				}
			}
		}
	}
}

func TestReleaseWorkflowNoActivePublishPathInGate1(t *testing.T) {
	// Gate 1 boundary: no active workflow in .github/workflows/ may create or
	// publish GitHub Releases, trigger on version tags, or reference release
	// signing/Apple secrets.
	matches, err := filepath.Glob("../.github/workflows/*.y*ml")
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range matches {
		base := filepath.Base(path)
		if base == "release.yml" || base == "release.yaml" {
			t.Errorf("active release workflow %s must not exist in Gate 1 (keep inactive template outside .github/workflows/)", base)
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		text := string(raw)
		for _, forbidden := range []string{
			"gh release",
			"contents: write",
			"release-publish",
			"release-macos-signing",
			"APPLE_DEVELOPER_ID_CERT",
			"APPLE_NOTARY_KEY",
			"RELEASE_SIGNING_PRIVATE_KEY",
		} {
			if strings.Contains(text, forbidden) {
				t.Errorf("active workflow %s contains forbidden Gate 1 release surface %q", base, forbidden)
			}
		}
	}
}

func TestReleaseWorkflowInactiveTemplateContract(t *testing.T) {
	templatePath := "../docs/release/release.yml.template"
	raw, err := os.ReadFile(templatePath)
	if err != nil {
		t.Fatal(err)
	}
	text := string(raw)
	for _, forbidden := range []string{
		"install.sh",
		"--install-template",
	} {
		if strings.Contains(text, forbidden) {
			t.Errorf("template must not reference deferred device-phase installer asset %q", forbidden)
		}
	}

	var doc releaseWorkflowDoc
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	if len(doc.Permissions) != 0 {
		t.Errorf("template top-level permissions must be empty {}, got %#v", doc.Permissions)
	}
	if doc.Concurrency.CancelInProgress == nil || *doc.Concurrency.CancelInProgress {
		t.Errorf("template concurrency.cancel-in-progress must be false")
	}
	onMap, ok := doc.On.(map[string]any)
	if !ok {
		t.Fatalf("template on trigger must be a map")
	}
	if len(onMap) != 1 || onMap["push"] == nil {
		t.Fatalf("template must trigger ONLY on push tags, got %#v", onMap)
	}
	pushMap, ok := onMap["push"].(map[string]any)
	if !ok || pushMap["tags"] == nil || pushMap["branches"] != nil {
		t.Fatalf("template push trigger must target tags only, got %#v", pushMap)
	}

	verifyJob, ok := doc.Jobs["verify-tag"]
	if !ok || len(verifyJob.Steps) == 0 {
		t.Fatalf("template verify-tag job missing")
	}
	firstRun := verifyJob.Steps[0].Run
	if !strings.Contains(firstRun, "INCOMPLETE_TEMPLATE_DO_NOT_ACTIVATE") || !strings.Contains(firstRun, "exit 1") {
		t.Errorf("template verify-tag first step must fail closed with INCOMPLETE_TEMPLATE_DO_NOT_ACTIVATE guard, got %q", firstRun)
	}

	macJob, ok := doc.Jobs["build-macos"]
	if !ok || macJob.Environment != "release-macos-signing" {
		t.Errorf("build-macos must use environment release-macos-signing")
	}
	pubJob, ok := doc.Jobs["sign-and-draft-release"]
	if !ok || pubJob.Environment != "release-publish" {
		t.Errorf("sign-and-draft-release must use environment release-publish")
	}
	if pubJob.Permissions["contents"] != "write" {
		t.Errorf("sign-and-draft-release must scope contents: write")
	}
	if !strings.Contains(text, "--draft") {
		t.Errorf("template must create DRAFT releases only (--draft)")
	}

	// Verify template SHA pins agree with active workflows and follow repo rules.
	workflows := map[string]workflowContract{}
	activeMatches, err := filepath.Glob("../.github/workflows/*.yml")
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range activeMatches {
		workflows[filepath.Base(p)], _ = readWorkflow(t, p)
	}
	workflows["release.yml.template"], _ = readWorkflow(t, templatePath)
	if _, conflicts := actionPinConflicts(workflows); len(conflicts) > 0 {
		t.Errorf("template action pins conflict with active workflows: %v", conflicts)
	}
	for jobName, job := range doc.Jobs {
		for _, step := range job.Steps {
			if strings.HasPrefix(step.Uses, "actions/checkout@") && step.With["persist-credentials"] != false {
				t.Errorf("template job %s checkout must set persist-credentials: false", jobName)
			}
			if strings.HasPrefix(step.Uses, "actions/setup-go@") && (step.With["go-version-file"] != "go.mod" || step.With["go-version"] != nil) {
				t.Errorf("template job %s setup-go must use go-version-file: go.mod", jobName)
			}
		}
	}
}

func TestReleaseWorkflowNoRuntimeCmdDependency(t *testing.T) {
	// Ensure no production cmd/ binary depends on internal/releasepkg (release
	// packaging/signing) and default signed-release rollout remains inactive
	// with empty production trust keys in this stage.
	if releaseverify.DefaultToSignedReleases {
		t.Errorf("DefaultToSignedReleases must remain false in pre-activation stage")
	}
	if len(releaseverify.TrustedKeys) != 0 {
		t.Errorf("TrustedKeys must remain empty in secretless stage (got %d)", len(releaseverify.TrustedKeys))
	}
	if releaseverify.SignedReleasesActive() {
		t.Errorf("SignedReleasesActive() must remain false in pre-activation stage")
	}
	cmd := exec.Command("go", "list", "-f", "{{.ImportPath}} {{join .Deps \" \"}}", "./cmd/...")
	cmd.Dir = ".."
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("go list ./cmd/... failed: %v: %s", err, out)
	}
	for _, line := range strings.Split(strings.TrimSpace(string(out)), "\n") {
		if strings.Contains(line, "/internal/releasepkg") {
			t.Errorf("production cmd package must not depend on release packager/signer: %s", line)
		}
	}
}
