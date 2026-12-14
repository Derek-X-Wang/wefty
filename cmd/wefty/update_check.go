package main

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/Derek-X-Wang/wefty/internal/durable"
	"github.com/Derek-X-Wang/wefty/internal/releaseverify"
)

const (
	updateCheckCacheName   = "update-check.json"
	updateCheckCacheTTL    = 24 * time.Hour
	updateCheckNoEnv       = "WEFTY_NO_UPDATE_CHECK"
	updateCheckStatusLimit = 2 * time.Second
	updateCheckLiveLimit   = 15 * time.Second
)

const (
	updateStateAvailable       = "update_available"
	updateStateUpToDate        = "up_to_date"
	updateStateAheadOfLatest   = "ahead_of_latest"
	updateStateNonReleaseBuild = "non_release_build"
	updateStateUnverified      = "unverified"
	updateStateDisabled        = "disabled"
)

type updateCheckResult struct {
	CheckedAt      time.Time `json:"checked_at"`
	State          string    `json:"state"`
	CurrentVersion string    `json:"current_version,omitempty"`
	LatestVersion  string    `json:"latest_version,omitempty"`
	LatestCommit   string    `json:"latest_commit,omitempty"`
	ManifestSHA256 string    `json:"manifest_sha256,omitempty"`
	KeyID          string    `json:"key_id,omitempty"`
	Reason         string    `json:"reason,omitempty"`
	RetiringNotice string    `json:"retiring_notice,omitempty"`
	Cached         bool      `json:"cached,omitempty"`
}

func updateCheckDisabled() bool {
	return strings.TrimSpace(os.Getenv(updateCheckNoEnv)) == "1"
}

func resolveCurrentVersion(installedVersion string) string {
	if strings.TrimSpace(installedVersion) != "" {
		return strings.TrimSpace(installedVersion)
	}
	return version
}

// performLiveUpdateCheck queries and cryptographically verifies the latest stable
// release manifest without downloading binary archives or mutating any file.
// It never asserts "up_to_date" without a valid signature.
func performLiveUpdateCheck(ctx context.Context, client *releaseverify.Client, currentVersion string, now time.Time) updateCheckResult {
	if now.IsZero() {
		now = time.Now().UTC()
	}
	currentVersion = resolveCurrentVersion(currentVersion)
	if client == nil {
		client = releaseverify.DefaultClient()
	}
	res := updateCheckResult{
		CheckedAt:      now.UTC(),
		CurrentVersion: currentVersion,
	}
	if len(client.Keys) == 0 {
		res.State = updateStateUnverified
		res.Reason = "no_trusted_keys"
		return res
	}
	verified, err := client.FetchAndVerifyManifest(ctx, "", "", false)
	if err != nil {
		res.State = updateStateUnverified
		res.Reason = classifyUpdateCheckError(err)
		return res
	}
	res.LatestVersion = verified.Manifest.Version
	res.LatestCommit = verified.Manifest.Commit
	res.ManifestSHA256 = verified.ManifestSHA256
	res.KeyID = verified.Manifest.KeyID
	res.RetiringNotice = verified.Signature.RetiringNotice

	cmp, err := releaseverify.CompareReleaseTags(verified.Manifest.Version, currentVersion, client.AllowTestOnly)
	if err != nil {
		// Current build is "dev", a git commit SHA, or otherwise not a SemVer release tag.
		res.State = updateStateNonReleaseBuild
		return res
	}
	switch {
	case cmp > 0:
		res.State = updateStateAvailable
	case cmp == 0:
		res.State = updateStateUpToDate
	default:
		res.State = updateStateAheadOfLatest
	}
	return res
}

func classifyUpdateCheckError(err error) string {
	if err == nil {
		return ""
	}
	if errors.Is(err, releaseverify.ErrNoTrustedKeys) {
		return "no_trusted_keys"
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return "timeout"
	}
	var netErr net.Error
	if errors.As(err, &netErr) {
		if netErr.Timeout() {
			return "timeout"
		}
		return "offline"
	}
	msg := strings.ToLower(err.Error())
	switch {
	case strings.Contains(msg, "signature"), strings.Contains(msg, "sshsig"), strings.Contains(msg, "trusted keyset"):
		return "signature_invalid"
	case strings.Contains(msg, "does not contain target"), strings.Contains(msg, "unsupported platform"):
		return "target_missing"
	case strings.Contains(msg, "decode release manifest"), strings.Contains(msg, "parse latest release"):
		return "invalid_manifest"
	case strings.Contains(msg, "http "):
		return "http_error"
	case strings.Contains(msg, "connection refused"), strings.Contains(msg, "no such host"), strings.Contains(msg, "network is unreachable"), strings.Contains(msg, "dial tcp"):
		return "offline"
	default:
		return "verification_failed"
	}
}

func readUpdateCheckCache(configDir string) (updateCheckResult, bool) {
	if configDir == "" {
		return updateCheckResult{}, false
	}
	path := filepath.Join(configDir, updateCheckCacheName)
	info, err := os.Lstat(path)
	if err != nil || !info.Mode().IsRegular() || info.Size() > 64<<10 {
		return updateCheckResult{}, false
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return updateCheckResult{}, false
	}
	var cached updateCheckResult
	if err := json.Unmarshal(raw, &cached); err != nil {
		return updateCheckResult{}, false
	}
	if cached.CheckedAt.IsZero() || cached.State == "" {
		return updateCheckResult{}, false
	}
	// Never trust a cached "up_to_date", "ahead_of_latest", or "update_available"
	// entry that lacks verified manifest provenance.
	if (cached.State == updateStateUpToDate || cached.State == updateStateAheadOfLatest || cached.State == updateStateAvailable) &&
		(cached.LatestVersion == "" || cached.ManifestSHA256 == "" || cached.KeyID == "") {
		return updateCheckResult{}, false
	}
	return cached, true
}

func writeUpdateCheckCache(configDir string, res updateCheckResult) {
	if configDir == "" {
		return
	}
	info, err := os.Lstat(configDir)
	if err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return
	}
	toSave := res
	toSave.Cached = false
	payload, err := json.MarshalIndent(toSave, "", "  ")
	if err != nil {
		return
	}
	root, err := os.OpenRoot(configDir)
	if err != nil {
		return
	}
	defer root.Close()
	_ = durable.WriteFileMode(root, updateCheckCacheName, append(payload, '\n'), 0o600)
}

func checkUpdateAdvisory(ctx context.Context, configDir string, client *releaseverify.Client, currentVersion string, now time.Time, budget time.Duration) updateCheckResult {
	if now.IsZero() {
		now = time.Now().UTC()
	}
	currentVersion = resolveCurrentVersion(currentVersion)
	if updateCheckDisabled() {
		return updateCheckResult{
			CheckedAt:      now.UTC(),
			State:          updateStateDisabled,
			CurrentVersion: currentVersion,
			Reason:         "env_disabled",
		}
	}
	if cached, ok := readUpdateCheckCache(configDir); ok {
		age := now.Sub(cached.CheckedAt)
		if age >= 0 && age < updateCheckCacheTTL && cached.CurrentVersion == currentVersion {
			cached.Cached = true
			return cached
		}
	}
	probeCtx, cancel := context.WithTimeout(ctx, budget)
	defer cancel()
	res := performLiveUpdateCheck(probeCtx, client, currentVersion, now)
	// Persist verified results (and offline/unverified when keys exist) only if
	// configDir already exists; never create directories on read-only checks.
	if res.Reason != "no_trusted_keys" {
		writeUpdateCheckCache(configDir, res)
	}
	return res
}

func statusUpdateConfigDir(nodeConfigPath string) string {
	if nodeConfigPath == "" {
		nodeConfigPath = defaultNodeConfigPath()
	}
	if nodeConfigPath == "" {
		return ""
	}
	return filepath.Dir(nodeConfigPath)
}
