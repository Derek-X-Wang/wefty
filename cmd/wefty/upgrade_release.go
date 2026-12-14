package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/Derek-X-Wang/wefty/internal/releaseverify"
)

type releaseReceiptMeta struct {
	InstallSource  string
	ReleaseCommit  string
	ManifestSHA256 string
	SigningKeyID   string
}

func upgradeUsesSource(op upgradeHost) bool {
	if op.fromSource || op.pin != "" {
		return true
	}
	// Explicit signed-release routes ALWAYS enter signed mode and fail closed;
	// they never switch to source on error (including ErrNoTrustedKeys).
	if op.requestRelease || op.releaseVersion != "" {
		return false
	}
	// An injected test release client exercises signed mode directly.
	if op.releaseClient != nil {
		return false
	}
	// Bare `wefty upgrade` uses signed releases once Gate 2 activates compiled-in
	// TrustedKeys. While signed rollout is inactive (Gate 1), bare `wefty upgrade`
	// upfront retains the pre-PR source-upgrade path.
	return !releaseverify.SignedReleasesActive()
}

func releaseClientForUpgrade(host setupHost, op upgradeHost) *releaseverify.Client {
	if op.releaseClient != nil {
		return op.releaseClient
	}
	c := releaseverify.DefaultClient()
	if host.goos != "" {
		c.GOOS = host.goos
	}
	return c
}

// prepareReleaseUpgrade downloads, cryptographically verifies, and stages a
// signed release into the confined upgrade stage directory before any drain or
// installed-file mutation. It requires neither go nor git on the host.
func prepareReleaseUpgrade(ctx context.Context, host setupHost, op upgradeHost, paths setupPaths, stage, source, destination string, requiredBinaries []string, warnings io.Writer) (string, releaseReceiptMeta, error) {
	client := releaseClientForUpgrade(host, op)
	skillsDir := filepath.Join(source, "skills")
	workDir := filepath.Join(stage, "release-work")
	for _, dir := range []string{skillsDir, workDir} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return "", releaseReceiptMeta{}, err
		}
	}
	currentVersion := antiDowngradeVersion(paths.nodeConfig)
	staged, err := client.DownloadAndStage(ctx, releaseverify.StageRequest{
		Tag:              op.releaseVersion,
		CurrentVersion:   currentVersion,
		AllowDowngrade:   op.allowDowngrade,
		RequiredBinaries: requiredBinaries,
		BinariesDir:      destination,
		SkillsDir:        skillsDir,
		WorkDir:          workDir,
	})
	if err != nil {
		return "", releaseReceiptMeta{}, err
	}
	if staged.Verified.Signature.RetiringNotice != "" && warnings != nil {
		_, _ = fmt.Fprintln(warnings, "Warning:", staged.Verified.Signature.RetiringNotice)
	}
	meta := releaseReceiptMeta{
		InstallSource:  "release",
		ReleaseCommit:  staged.Verified.Manifest.Commit,
		ManifestSHA256: staged.Verified.ManifestSHA256,
		SigningKeyID:   staged.Verified.Manifest.KeyID,
	}
	return staged.Verified.Manifest.Version, meta, nil
}

func executeUpgradeCheck(ctx context.Context, host setupHost, options globalOptions, stdout io.Writer) error {
	var configDir string
	var current string
	if host.home != "" && filepath.IsAbs(host.home) {
		if home, err := filepath.EvalSymlinks(host.home); err == nil {
			if paths, issues := resolveFleetMaintenancePaths(home, host); len(issues) == 0 {
				configDir = paths.config
				current = installedStackVersion(paths.nodeConfig)
			}
		}
	}
	current = resolveCurrentVersion(current)
	var client *releaseverify.Client
	if host.upgrade != nil && host.upgrade.releaseClient != nil {
		client = host.upgrade.releaseClient
	} else {
		client = releaseverify.DefaultClient()
		if host.goos != "" {
			client.GOOS = host.goos
		}
	}
	now := time.Now().UTC()
	if host.upgrade != nil && host.upgrade.now != nil {
		now = host.upgrade.now().UTC()
	}

	var res updateCheckResult
	if updateCheckDisabled() {
		res = updateCheckResult{
			CheckedAt:      now,
			State:          updateStateDisabled,
			CurrentVersion: current,
			Reason:         "env_disabled",
		}
	} else {
		probeCtx, cancel := context.WithTimeout(ctx, updateCheckLiveLimit)
		defer cancel()
		res = performLiveUpdateCheck(probeCtx, client, current, now)
		if res.Reason != "no_trusted_keys" {
			writeUpdateCheckCache(configDir, res)
		}
	}

	if options.jsonOutput {
		return writeJSON(stdout, map[string]any{"update_check": res})
	}
	return writeUpdateCheckText(stdout, res)
}

func writeUpdateCheckText(w io.Writer, res updateCheckResult) error {
	switch res.State {
	case updateStateAvailable:
		_, err := fmt.Fprintf(w, "Update available: %s -> %s (verified by %s; never auto-upgrades).\nRun `wefty upgrade --version %s` (control plane first, then joining machines).\n",
			res.CurrentVersion, res.LatestVersion, res.KeyID, res.LatestVersion)
		return err
	case updateStateUpToDate:
		_, err := fmt.Fprintf(w, "Up to date: %s (verified against %s by %s).\n", res.CurrentVersion, res.LatestVersion, res.KeyID)
		return err
	case updateStateAheadOfLatest:
		_, err := fmt.Fprintf(w, "Installed version %s is newer than the latest verified stable release %s (verified by %s).\n", res.CurrentVersion, res.LatestVersion, res.KeyID)
		return err
	case updateStateNonReleaseBuild:
		_, err := fmt.Fprintf(w, "Non-release build: %s (latest verified release: %s by %s).\nRun `wefty upgrade --version %s` to switch to a signed release.\n",
			res.CurrentVersion, res.LatestVersion, res.KeyID, res.LatestVersion)
		return err
	case updateStateDisabled:
		_, err := fmt.Fprintf(w, "Update check disabled (%s=1); installed version: %s.\n", updateCheckNoEnv, res.CurrentVersion)
		return err
	default:
		reason := res.Reason
		if strings.TrimSpace(reason) == "" {
			reason = "unknown"
		}
		_, err := fmt.Fprintf(w, "Update check unverified (%s); installed version: %s (never assumed up to date).\n", reason, res.CurrentVersion)
		return err
	}
}

// maxSemVerTag returns the highest valid release SemVer tag among candidates,
// or "" if none is a valid SemVer release tag.
func maxSemVerTag(candidates ...string) string {
	best := ""
	for _, c := range candidates {
		c = strings.TrimSpace(c)
		if c == "" {
			continue
		}
		if _, _, err := releaseverify.ParseReleaseTag(c); err != nil {
			continue
		}
		if best == "" {
			best = c
			continue
		}
		if cmp, err := releaseverify.CompareReleaseTags(c, best, false); err == nil && cmp > 0 {
			best = c
		}
	}
	return best
}

// antiDowngradeVersion returns the effective floor version for anti-downgrade
// checks, preserving any recorded AntiDowngradeFloor even after a refused
// rollback clears InstalledVersion.
func antiDowngradeVersion(nodeConfigPath string) string {
	if nodeConfigPath == "" {
		nodeConfigPath = defaultNodeConfigPath()
	}
	if nodeConfigPath == "" {
		return ""
	}
	path := filepath.Join(filepath.Dir(nodeConfigPath), setupManifestName)
	info, err := os.Lstat(path)
	if err != nil || !info.Mode().IsRegular() || info.Size() > 1<<20 {
		return ""
	}
	payload, err := os.ReadFile(path)
	if err != nil {
		return ""
	}
	var manifest setupManifest
	if json.Unmarshal(payload, &manifest) != nil || manifest.Version != 1 {
		return ""
	}
	if floor := maxSemVerTag(manifest.InstalledVersion, manifest.AntiDowngradeFloor); floor != "" {
		return floor
	}
	return manifest.InstalledVersion
}
