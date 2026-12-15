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
	var manifest setupManifest
	dec := json.NewDecoder(bytes.NewReader(payload))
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
