package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"github.com/Derek-X-Wang/wefty/internal/releaseverify"
)

// stageReleaseUpgrade downloads and verifies a signed release into a fresh
// subdirectory inside stageRoot (which must already exist). In production it
// always uses releaseverify.DefaultClient() (fail-closed, never falling back
// to source builds); isolated cmd/wefty tests may provide op.stageRelease.
func stageReleaseUpgrade(ctx context.Context, op upgradeHost, stageRoot, role, currentVersion, antiDowngradeFloor string) (releaseverify.StagedRelease, error) {
	req := releaseverify.StageRequest{
		Tag:                op.releaseTag,
		CurrentVersion:     currentVersion,
		AntiDowngradeFloor: antiDowngradeFloor,
		AllowDowngrade:     op.allowDowngrade,
		Role:               role,
		StageDir:           filepath.Join(stageRoot, "release"),
	}
	if op.stageRelease != nil {
		return op.stageRelease(ctx, req)
	}
	return releaseverify.DefaultClient().DownloadAndStage(ctx, req)
}

// readSignedUpgradeReceipt reads and validates setup-files.json fail-closed for
// explicit signed release upgrades. Missing, unreadable, symlinked, oversized,
// malformed, or non-v1 receipts fail closed; valid legacy v1 receipts that omit
// installed_version or anti_downgrade_floor are preserved and return empty strings.
func readSignedUpgradeReceipt(paths setupPaths) (installedVersion, antiDowngradeFloor string, err error) {
	root, err := os.OpenRoot(paths.config)
	if err != nil {
		return "", "", fmt.Errorf("open upgrade config directory: %w", err)
	}
	defer root.Close()
	info, err := root.Lstat(setupManifestName)
	if err != nil {
		return "", "", fmt.Errorf("read setup receipt %s: %w", setupManifestName, err)
	}
	if !info.Mode().IsRegular() {
		return "", "", fmt.Errorf("setup receipt %s must be a regular file", setupManifestName)
	}
	if info.Size() > 1<<20 {
		return "", "", fmt.Errorf("setup receipt %s exceeds maximum size", setupManifestName)
	}
	payload, err := root.ReadFile(setupManifestName)
	if err != nil {
		return "", "", fmt.Errorf("read setup receipt %s: %w", setupManifestName, err)
	}
	if err := rejectDuplicateJSONKeys(payload); err != nil {
		return "", "", fmt.Errorf("setup receipt %s: %w", setupManifestName, err)
	}
	var manifest setupManifest
	dec := json.NewDecoder(bytes.NewReader(payload))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&manifest); err != nil {
		return "", "", fmt.Errorf("parse setup receipt %s: %w", setupManifestName, err)
	}
	if err := dec.Decode(new(any)); !errors.Is(err, io.EOF) {
		return "", "", fmt.Errorf("setup receipt %s contains trailing data", setupManifestName)
	}
	if manifest.Version != 1 {
		return "", "", fmt.Errorf("unsupported setup receipt version %d (want 1)", manifest.Version)
	}
	if manifest.AntiDowngradeFloor != "" {
		if _, _, err := releaseverify.ParseReleaseTag(manifest.AntiDowngradeFloor); err != nil {
			return "", "", fmt.Errorf("invalid anti_downgrade_floor %q in setup receipt: %w", manifest.AntiDowngradeFloor, err)
		}
	}
	return manifest.InstalledVersion, manifest.AntiDowngradeFloor, nil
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

// readSignedUpgradeRecoveryFloor inspects any existing upgrade-drain.json
// recovery record before evaluating a signed candidate. A corrupt/unreadable
// recovery record or a signed recovery record missing a valid candidate_floor
// fails closed immediately; a valid signed recovery record contributes its
// candidate_floor to the effective anti-downgrade floor. Old valid non-signed
// drain receipts are retained and return empty floor.
func readSignedUpgradeRecoveryFloor(paths setupPaths) (string, error) {
	drain, err := readUpgradeDrain(paths.config)
	if errors.Is(err, fs.ErrNotExist) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("unresolved upgrade drain receipt: %w", err)
	}
	return drain.CandidateFloor, nil
}

// persistSignedAntiDowngradeFloor monotonically raises anti_downgrade_floor in
// setup-files.json without altering installed files or UpgradeSource. Called
// during interrupted signed-drain reconciliation before removing upgrade-drain.json.
func persistSignedAntiDowngradeFloor(paths setupPaths, candidateFloor string) error {
	if _, _, err := releaseverify.ParseReleaseTag(candidateFloor); err != nil {
		return fmt.Errorf("invalid candidate floor %q: %w", candidateFloor, err)
	}
	root, err := os.OpenRoot(paths.home)
	if err != nil {
		return err
	}
	defer root.Close()
	rel := filepath.Join(paths.configRel, setupManifestName)
	payload, err := root.ReadFile(rel)
	if err != nil {
		return err
	}
	if err := rejectDuplicateJSONKeys(payload); err != nil {
		return fmt.Errorf("setup receipt %s: %w", setupManifestName, err)
	}
	var manifest setupManifest
	if err := json.Unmarshal(payload, &manifest); err != nil {
		return err
	}
	if manifest.Version != 1 {
		return fmt.Errorf("unsupported setup receipt version %d", manifest.Version)
	}
	next := higherReleaseTag(higherReleaseTag(manifest.AntiDowngradeFloor, manifest.InstalledVersion), candidateFloor)
	if next == manifest.AntiDowngradeFloor {
		return nil
	}
	manifest.AntiDowngradeFloor = next
	updated, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return err
	}
	_, err = convergeHomeFile(root, setupFile{folder: paths.configRel, name: setupManifestName, payload: append(updated, '\n'), mode: 0o600})
	return err
}

// hasUpgradeDrainReceipt reports whether a durable interrupted-drain receipt
// currently exists in paths.config (failing closed on unexpected stat errors).
func hasUpgradeDrainReceipt(paths setupPaths) (bool, error) {
	root, err := os.OpenRoot(paths.config)
	if err != nil {
		return false, fmt.Errorf("open upgrade config directory: %w", err)
	}
	defer root.Close()
	_, err = root.Lstat(upgradeDrainFile)
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("inspect interrupted upgrade drain receipt: %w", err)
	}
	return true, nil
}

// higherReleaseTag returns the higher valid SemVer release tag of a and b,
// ignoring empty or non-release (e.g. git commit SHA) strings.
func higherReleaseTag(a, b string) string {
	va, _, errA := releaseverify.ParseReleaseTag(a)
	vb, _, errB := releaseverify.ParseReleaseTag(b)
	switch {
	case errA != nil && errB != nil:
		return ""
	case errA != nil:
		return b
	case errB != nil:
		return a
	case releaseverify.CompareSemVer(va, vb) >= 0:
		return a
	default:
		return b
	}
}

// nextAntiDowngradeFloor computes the persisted anti-downgrade floor after a
// verified release upgrade completes. Normal upgrades advance monotonically;
// an explicit --allow-downgrade sets the floor to the newly installed release.
func nextAntiDowngradeFloor(existing, installed string, allowDowngrade bool) string {
	if _, _, err := releaseverify.ParseReleaseTag(installed); err != nil {
		return existing
	}
	if allowDowngrade {
		return installed
	}
	return higherReleaseTag(existing, installed)
}

// cleanStaleUpgradeDirs removes prior .upgrade-* scratch directories inside
// dataDir while skipping keepBase (the currently active staging directory).
func cleanStaleUpgradeDirs(dataDir, keepBase string) error {
	entries, err := os.ReadDir(dataDir)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasPrefix(name, ".upgrade-") || (keepBase != "" && name == keepBase) {
			continue
		}
		if err := os.RemoveAll(filepath.Join(dataDir, name)); err != nil {
			return err
		}
	}
	return nil
}

// checkPlainConversionReadyForUpgrade verifies without writing anything that no
// incomplete plain-to-fleet conversion blocks upgrade. Retiring a completed
// conversion runs only after verification and staging pass.
func checkPlainConversionReadyForUpgrade(paths setupPaths) error {
	conversion, err := readPlainConversion(paths)
	if err != nil || conversion == nil {
		return err
	}
	completed, err := plainConversionCompleted(paths, conversion)
	if err != nil {
		return err
	}
	if !completed {
		return errors.New("plain conversion is incomplete; resume setup --role join --convert-plain")
	}
	return nil
}

// verifyUpgradeDataDir ensures paths.data is an existing real directory (not a symlink).
func verifyUpgradeDataDir(dataDir string) error {
	info, err := os.Lstat(dataDir)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return fmt.Errorf("upgrade data path %s does not exist", dataDir)
		}
		return err
	}
	if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("upgrade source path %s must be a real folder", dataDir)
	}
	return nil
}

// validateStagedReleaseSkills opens skillsDir confined via os.OpenRoot, verifies
// wefty/SKILL.md is an existing non-empty regular file, and loads all skill files
// via setupSkillFilesFrom before any existing-state mutation or AlreadyAt return.
func validateStagedReleaseSkills(paths setupPaths, skillsDir string) ([]setupFile, *os.Root, error) {
	root, err := os.OpenRoot(skillsDir)
	if err != nil {
		return nil, nil, fmt.Errorf("upgrade skill source: %w", err)
	}
	skillRel := filepath.FromSlash("wefty/SKILL.md")
	info, err := root.Lstat(skillRel)
	if err != nil {
		_ = root.Close()
		return nil, nil, fmt.Errorf("staged skill %s missing or unreadable: %w", skillRel, err)
	}
	if !info.Mode().IsRegular() || info.Size() <= 0 {
		_ = root.Close()
		return nil, nil, fmt.Errorf("staged skill %s must be a non-empty regular file", skillRel)
	}
	skills, err := setupSkillFilesFrom(paths, root.FS())
	if err != nil {
		_ = root.Close()
		return nil, nil, err
	}
	if len(paths.skillTargets) > 0 && len(skills) == 0 {
		_ = root.Close()
		return nil, nil, errors.New("staged skill directory produced no installable skill files")
	}
	return skills, root, nil
}
