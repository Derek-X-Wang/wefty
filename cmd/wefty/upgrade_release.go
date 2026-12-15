package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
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

func readSetupReceiptMeta(paths setupPaths) (installedVersion, antiDowngradeFloor string) {
	path := filepath.Join(paths.config, setupManifestName)
	info, err := os.Lstat(path)
	if err != nil || !info.Mode().IsRegular() || info.Size() > 1<<20 {
		return "", ""
	}
	payload, err := os.ReadFile(path)
	if err != nil {
		return "", ""
	}
	var manifest setupManifest
	if json.Unmarshal(payload, &manifest) != nil || manifest.Version != 1 {
		return "", ""
	}
	return manifest.InstalledVersion, manifest.AntiDowngradeFloor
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
