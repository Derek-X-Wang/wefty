package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/Derek-X-Wang/wefty/internal/connprofile"
	"github.com/Derek-X-Wang/wefty/internal/releaseverify"
	"github.com/Derek-X-Wang/wefty/internal/serviceplan"
	"github.com/Derek-X-Wang/wefty/internal/upgradestate"
	"github.com/Derek-X-Wang/wefty/runner/ocicontrol"
)

// releaseCheckSteps records each read-only verification and preflight stage.
type releaseCheckSteps struct {
	ReceiptValid       bool `json:"receipt_valid"`
	SignatureAndStage  bool `json:"signature_and_stage"`
	BinaryVersionMatch bool `json:"binary_version_match"`
	ProfilePreflight   bool `json:"profile_preflight"`
	StatePreflight     bool `json:"state_preflight"`
	StatePreflightNA   bool `json:"state_preflight_not_applicable,omitempty"`
	SkillsValidated    bool `json:"skills_validated"`
}

// releaseCheckReport summarizes a strictly read-only signed release verification
// and local preflight check. It never mutates installed binaries, services,
// claims, live databases, receipts, conversion records, or prior scratch folders.
type releaseCheckReport struct {
	Mode             string            `json:"mode"`
	Status           string            `json:"status"`
	TrustConfigured  bool              `json:"trust_configured"`
	TrustSource      string            `json:"trust_source"`
	Role             string            `json:"role,omitempty"`
	CurrentVersion   string            `json:"current_version,omitempty"`
	CandidateVersion string            `json:"candidate_version,omitempty"`
	CandidateCommit  string            `json:"candidate_commit,omitempty"`
	SigningKeyID     string            `json:"signing_key_id,omitempty"`
	ManifestSHA256   string            `json:"manifest_sha256,omitempty"`
	AlreadyInstalled bool              `json:"already_installed,omitempty"`
	Checks           releaseCheckSteps `json:"checks"`
	RefusalCode      string            `json:"refusal_code,omitempty"`
	RefusalReason    string            `json:"refusal_reason,omitempty"`
	NextStep         string            `json:"next_step,omitempty"`
}

func executeReleaseCheckWithHost(ctx context.Context, host setupHost, tag string, options globalOptions, stdout io.Writer) error {
	report, err := runSignedReleaseCheck(ctx, host, tag)
	if options.jsonOutput {
		if writeErr := writeJSON(stdout, report); writeErr != nil {
			return errors.Join(err, writeErr)
		}
		return err
	}
	if writeErr := writeReleaseCheckText(stdout, report); writeErr != nil {
		return errors.Join(err, writeErr)
	}
	return err
}

func writeReleaseCheckText(w io.Writer, r releaseCheckReport) error {
	var b strings.Builder
	fmt.Fprintf(&b, "Signed release check (%s): %s\n", r.Mode, r.Status)
	fmt.Fprintf(&b, "Production trust configured: %t (source: %s)\n", r.TrustConfigured, r.TrustSource)
	if r.Role != "" {
		fmt.Fprintf(&b, "Installation role: %s\n", r.Role)
	}
	if r.CurrentVersion != "" {
		fmt.Fprintf(&b, "Current installed version: %s\n", r.CurrentVersion)
	}
	if r.CandidateVersion != "" {
		fmt.Fprintf(&b, "Candidate release: %s", r.CandidateVersion)
		if r.CandidateCommit != "" {
			fmt.Fprintf(&b, " (commit %s)", r.CandidateCommit)
		}
		b.WriteByte('\n')
	}
	if r.SigningKeyID != "" {
		fmt.Fprintf(&b, "Signing key ID: %s\n", r.SigningKeyID)
	}
	if r.ManifestSHA256 != "" {
		fmt.Fprintf(&b, "Manifest digest: %s\n", r.ManifestSHA256)
	}
	if r.AlreadyInstalled {
		b.WriteString("Already installed: yes (installed binaries match candidate)\n")
	}
	stateStatus := fmt.Sprintf("%t", r.Checks.StatePreflight)
	if r.Checks.StatePreflightNA {
		stateStatus = "n/a (join role has no local L1/L3 SQLite)"
	}
	fmt.Fprintf(&b, "Checks: receipt=%t signature_and_stage=%t binary_version=%t profile_preflight=%t state_preflight=%s skills=%t\n",
		r.Checks.ReceiptValid, r.Checks.SignatureAndStage, r.Checks.BinaryVersionMatch,
		r.Checks.ProfilePreflight, stateStatus, r.Checks.SkillsValidated)
	if r.Status == "refused" {
		fmt.Fprintf(&b, "Refusal [%s]: %s\n", r.RefusalCode, r.RefusalReason)
	}
	if r.NextStep != "" {
		fmt.Fprintf(&b, "Note: %s\n", r.NextStep)
	}
	_, err := io.WriteString(w, b.String())
	return err
}

func classifyReleaseCheckRefusal(err error) string {
	switch {
	case errors.Is(err, releaseverify.ErrNoTrustedKeys):
		return "trust_not_configured"
	case errors.Is(err, releaseverify.ErrSignatureInvalid):
		return "signature_invalid"
	case errors.Is(err, releaseverify.ErrDowngradeRefused):
		return "downgrade_refused"
	case errors.Is(err, releaseverify.ErrDigestMismatch):
		return "digest_mismatch"
	case errors.Is(err, releaseverify.ErrUnsupportedPlatform):
		return "unsupported_platform"
	case errors.Is(err, releaseverify.ErrURLNotAllowed), errors.Is(err, releaseverify.ErrRedirectBlocked):
		return "url_blocked"
	case errors.Is(err, releaseverify.ErrManifestInvalid), errors.Is(err, releaseverify.ErrVersionOutOfRange):
		return "manifest_invalid"
	case errors.Is(err, releaseverify.ErrCodesignInvalid):
		return "codesign_invalid"
	default:
		return "check_refused"
	}
}

// runSignedReleaseCheck performs a strictly read-only signed release verification
// and local preflight check against the current installation. It writes ONLY to
// an ephemeral owned directory in os.TempDir() and removes that scratch directory
// on both success and failure. It never touches locks, old .upgrade-* directories,
// live databases, services, claims, receipts, or conversion records.
func runSignedReleaseCheck(ctx context.Context, host setupHost, tag string) (report releaseCheckReport, resultErr error) {
	hasTestSeam := host.upgrade != nil && host.upgrade.stageReleaseCheck != nil
	trustSource := "unconfigured_production"
	if releaseverify.SignedReleasesActive() {
		trustSource = "production"
	} else if hasTestSeam {
		trustSource = "test_seam"
	}
	report = releaseCheckReport{
		Mode:            "read_only_check",
		Status:          "refused",
		TrustConfigured: releaseverify.SignedReleasesActive(),
		TrustSource:     trustSource,
		NextStep:        "read-only check only; no installed files, services, claims, receipts, or databases were modified (signed release apply is a separate stage)",
	}
	refuse := func(code string, err error) (releaseCheckReport, error) {
		report.Status = "refused"
		report.RefusalCode = code
		report.RefusalReason = err.Error()
		return report, err
	}

	if host.euid == 0 {
		return refuse("invalid_environment", errors.New("wefty upgrade --check-release must run as the owner, never as root"))
	}
	if host.goos != "darwin" && host.goos != "linux" {
		return refuse("unsupported_platform", fmt.Errorf("wefty upgrade --check-release supports macOS and Linux installs; this machine runs %s", host.goos))
	}
	if !filepath.IsAbs(host.home) {
		return refuse("invalid_environment", errors.New("wefty upgrade --check-release needs an absolute home folder"))
	}
	if tag != "" {
		if _, _, err := releaseverify.ParseReleaseTag(tag); err != nil {
			return refuse("manifest_invalid", err)
		}
	}
	home, err := filepath.EvalSymlinks(host.home)
	if err != nil {
		return refuse("invalid_environment", err)
	}
	host.home = home
	paths, issues := resolveFleetMaintenancePaths(home, host)
	if len(issues) > 0 {
		return refuse("invalid_environment", issues[0].err)
	}

	// Read installed role, receipt, profile, and login PATH strictly read-only.
	fleetRole, err := selectUpgradeRole(paths)
	if err != nil {
		return refuse("install_unreadable", err)
	}
	receipt, err := readStrictSetupReceipt(paths)
	if err != nil {
		return refuse("receipt_invalid", err)
	}
	report.Checks.ReceiptValid = true
	report.CurrentVersion = receipt.InstalledVersion

	var (
		roleString   string
		names        []string
		loginPATH    string
		needStateDBs bool
		op           upgradeHost
	)
	if fleetRole != "" {
		profile, _, err := readFleetUpgradeInstall(paths, fleetRole)
		if err != nil {
			return refuse("install_unreadable", err)
		}
		plan, err := setupRolePlan(paths, fleetRole)
		if err != nil {
			return refuse("install_unreadable", err)
		}
		manager := fleetServiceManager{host: host}
		plist, err := os.ReadFile(filepath.Join(paths.launchAgents, manager.file(setupNodeAgentLabel)))
		if err != nil {
			return refuse("install_unreadable", err)
		}
		loginPATH, err = manager.recordedPATH(plist)
		if err != nil {
			return refuse("install_unreadable", err)
		}
		roleString = string(fleetRole)
		names = fleetUpgradeBinaries(plan)
		needStateDBs = fleetRole == serviceplan.ControlPlane
		op = fleetUpgradeOperations(host, paths, profile, plan)
	} else {
		if host.goos == "linux" {
			return refuse("unsupported_platform", errors.New("plain upgrade is Mac-only; on Linux use a fleet role install"))
		}
		if err := refuseRecordedFleetRole(paths, "upgrade"); err != nil {
			return refuse("install_unreadable", err)
		}
		profile, err := connprofile.Read(paths.profile)
		if err != nil {
			return refuse("install_unreadable", fmt.Errorf("check requires an installed stack; run wefty setup first: %w", err))
		}
		config, err := ocicontrol.ReadInstalledConfig(paths.nodeConfig)
		if err != nil {
			return refuse("install_unreadable", err)
		}
		if profile.Fabric != "plain" || config.ControlSocket != "" || config.NodeID != profile.Identities.Node {
			return refuse("install_unreadable", errors.New("check requires setup's plain-process node and matching connection profile"))
		}
		nodePlist := filepath.Join(paths.launchAgents, setupNodeAgentLabel+".plist")
		plist, err := os.ReadFile(nodePlist)
		if err != nil {
			return refuse("install_unreadable", err)
		}
		loginPATH, err = recordedNodePATH(plist)
		if err != nil {
			return refuse("install_unreadable", err)
		}
		roleString = "legacy-plain"
		names = setupBinaries
		needStateDBs = true
		op = upgradeOperations(host)
	}
	report.Role = roleString

	// Ephemeral owned scratch strictly outside $HOME and paths.data; cleaned on
	// both success and failure so zero existing files or old scratch are touched.
	scratchDir, err := os.MkdirTemp("", "wefty-.upgrade-check-*")
	if err != nil {
		return refuse("scratch_failed", err)
	}
	defer func() {
		if rmErr := os.RemoveAll(scratchDir); rmErr != nil {
			resultErr = errors.Join(resultErr, fmt.Errorf("remove ephemeral check scratch %s: %w", scratchDir, rmErr))
		}
	}()

	prep, cancel := context.WithTimeout(ctx, 15*time.Minute)
	defer cancel()

	stageReq := releaseverify.StageRequest{
		Tag:            tag,
		CurrentVersion: receipt.InstalledVersion,
		Role:           roleString,
		StageDir:       filepath.Join(scratchDir, "release"),
	}
	var staged releaseverify.StagedRelease
	if op.stageReleaseCheck != nil {
		staged, err = op.stageReleaseCheck(prep, stageReq)
	} else {
		staged, err = releaseverify.DefaultClient().DownloadAndStage(prep, stageReq)
	}
	if err != nil {
		return refuse(classifyReleaseCheckRefusal(err), fmt.Errorf("signed release verification failed: %w", err))
	}
	report.Checks.SignatureAndStage = true
	report.CandidateVersion = staged.Verified.Manifest.Version
	report.CandidateCommit = staged.Verified.Manifest.Commit
	report.SigningKeyID = staged.Verified.Signature.Key.ID
	report.ManifestSHA256 = staged.Verified.ManifestSHA256

	// 1. Verify binary digests and --version match candidate release version.
	candidateVersion := staged.Verified.Manifest.Version
	stagedDigests := make(map[string]string, len(names))
	for _, name := range names {
		binPath := filepath.Join(staged.BinariesDir, name)
		digest, err := executableDigest(binPath)
		if err != nil {
			return refuse("binary_version_failed", err)
		}
		stagedDigests[name] = digest
		output, err := op.command(prep, scratchDir, upgradeEnvironment(loginPATH), binPath, "--version")
		if err != nil || strings.TrimSpace(string(output)) != candidateVersion {
			return refuse("binary_version_failed", fmt.Errorf("candidate %s --version returned %q (%v), want %q", name, strings.TrimSpace(string(output)), err, candidateVersion))
		}
	}
	report.Checks.BinaryVersionMatch = true

	// 2. Verify profile readability read-only on all staged role binaries.
	if fleetRole != "" {
		if err := checkFleetUpgradeBinaries(prep, op, paths, fleetRole, staged.BinariesDir, loginPATH, names); err != nil {
			return refuse("profile_preflight_failed", err)
		}
	} else {
		if err := checkRollingProfiles(prep, op, paths, staged.BinariesDir, loginPATH); err != nil {
			return refuse("profile_preflight_failed", err)
		}
	}
	report.Checks.ProfilePreflight = true

	// 3. Verify SQLite state compatibility against safe ephemeral copies (never live DBs).
	if needStateDBs {
		for i, name := range []string{"wefty-l1", "wefty-l3"} {
			liveDB := filepath.Join(paths.data, []string{"l1.sqlite", "l3.sqlite"}[i])
			copyDB := filepath.Join(scratchDir, fmt.Sprintf("preflight-%d.sqlite", i))
			if err := upgradestate.Snapshot(prep, liveDB, copyDB); err != nil {
				return refuse("state_preflight_failed", fmt.Errorf("snapshot %s for read-only preflight: %w", filepath.Base(liveDB), err))
			}
			if _, err := op.command(prep, scratchDir, upgradeEnvironment(loginPATH), filepath.Join(staged.BinariesDir, name), "--state-preflight", "--db="+copyDB); err != nil {
				return refuse("state_preflight_failed", fmt.Errorf("%s --state-preflight failed: %w", name, err))
			}
		}
		report.Checks.StatePreflight = true
	} else {
		report.Checks.StatePreflightNA = true
	}

	// 4. Validate staged skill set confined via os.OpenRoot (non-empty regular SKILL.md).
	if err := validateStagedSkillSet(paths, staged.SkillsDir); err != nil {
		return refuse("skills_invalid", err)
	}
	report.Checks.SkillsValidated = true

	// Purely informational comparison against currently installed binaries.
	already := receipt.InstalledVersion == candidateVersion
	if already {
		for _, name := range names {
			installed, err := executableDigest(filepath.Join(paths.bin, name))
			if err != nil || installed != stagedDigests[name] || installed != receipt.Files[filepath.Join(paths.binRel, name)] {
				already = false
				break
			}
		}
	}
	report.AlreadyInstalled = already
	report.Status = "passed"
	return report, nil
}

// readStrictSetupReceipt reads setup-files.json strictly read-only, rejecting
// missing/unreadable/symlinked/oversized/malformed files and exact or
// case-folded duplicate JSON keys, while preserving valid legacy v1 receipts
// that omit optional fields such as installed_version.
func readStrictSetupReceipt(paths setupPaths) (setupManifest, error) {
	root, err := os.OpenRoot(paths.config)
	if err != nil {
		return setupManifest{}, fmt.Errorf("open config directory: %w", err)
	}
	defer root.Close()
	info, err := root.Lstat(setupManifestName)
	if err != nil {
		return setupManifest{}, fmt.Errorf("read setup receipt %s: %w", setupManifestName, err)
	}
	if !info.Mode().IsRegular() {
		return setupManifest{}, fmt.Errorf("setup receipt %s must be a regular file", setupManifestName)
	}
	if info.Size() > 1<<20 {
		return setupManifest{}, fmt.Errorf("setup receipt %s exceeds maximum size", setupManifestName)
	}
	payload, err := root.ReadFile(setupManifestName)
	if err != nil {
		return setupManifest{}, fmt.Errorf("read setup receipt %s: %w", setupManifestName, err)
	}
	if err := rejectDuplicateJSONKeys(payload); err != nil {
		return setupManifest{}, fmt.Errorf("setup receipt %s: %w", setupManifestName, err)
	}
	var manifest setupManifest
	dec := json.NewDecoder(bytes.NewReader(payload))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&manifest); err != nil {
		return setupManifest{}, fmt.Errorf("parse setup receipt %s: %w", setupManifestName, err)
	}
	if err := dec.Decode(new(any)); !errors.Is(err, io.EOF) {
		return setupManifest{}, fmt.Errorf("setup receipt %s contains trailing data", setupManifestName)
	}
	if manifest.Version != 1 {
		return setupManifest{}, fmt.Errorf("unsupported setup receipt version %d (want 1)", manifest.Version)
	}
	return manifest, nil
}

func validateStagedSkillSet(paths setupPaths, skillsDir string) error {
	root, err := os.OpenRoot(skillsDir)
	if err != nil {
		return fmt.Errorf("open staged skills directory: %w", err)
	}
	defer root.Close()
	skillRel := filepath.FromSlash("wefty/SKILL.md")
	info, err := root.Lstat(skillRel)
	if err != nil {
		return fmt.Errorf("staged skill %s missing or unreadable: %w", skillRel, err)
	}
	if !info.Mode().IsRegular() || info.Size() <= 0 {
		return fmt.Errorf("staged skill %s must be a non-empty regular file", skillRel)
	}
	skills, err := setupSkillFilesFrom(paths, root.FS())
	if err != nil {
		return err
	}
	if len(paths.skillTargets) > 0 && len(skills) == 0 {
		return errors.New("staged skill directory produced no installable skill files")
	}
	return nil
}

// rejectDuplicateJSONKeys walks the JSON token stream and rejects exact or
// case-folded conflicting keys within any JSON object (exact-case inside
// "files" maps so case-sensitive paths remain distinct).
func rejectDuplicateJSONKeys(raw []byte) error {
	dec := json.NewDecoder(bytes.NewReader(raw))
	if err := walkJSONNoDuplicateKeys(dec, false); err != nil {
		return err
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return errors.New("JSON contains trailing data")
	}
	return nil
}

func walkJSONNoDuplicateKeys(dec *json.Decoder, exactCase bool) error {
	tok, err := dec.Token()
	if err != nil {
		return err
	}
	delim, ok := tok.(json.Delim)
	if !ok {
		return nil
	}
	switch delim {
	case '{':
		seen := map[string]bool{}
		for dec.More() {
			keyTok, err := dec.Token()
			if err != nil {
				return err
			}
			key, ok := keyTok.(string)
			if !ok {
				return fmt.Errorf("expected JSON object key, got %T", keyTok)
			}
			norm := key
			if !exactCase {
				norm = strings.ToLower(key)
			}
			if seen[norm] {
				return fmt.Errorf("duplicate or conflicting JSON field %q", key)
			}
			seen[norm] = true
			childExact := exactCase || norm == "files"
			if err := walkJSONNoDuplicateKeys(dec, childExact); err != nil {
				return err
			}
		}
		if _, err := dec.Token(); err != nil {
			return err
		}
	case '[':
		for dec.More() {
			if err := walkJSONNoDuplicateKeys(dec, exactCase); err != nil {
				return err
			}
		}
		if _, err := dec.Token(); err != nil {
			return err
		}
	}
	return nil
}
