package releaseverify

import (
	"bufio"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strings"
	"sync"
	"time"
)

const (
	// DefaultAPIBaseURL is the GitHub REST API base URL used for latest stable tag discovery.
	DefaultAPIBaseURL = "https://api.github.com"

	maxLatestResponseBytes = 1 << 20 // 1 MiB
	maxRedirects           = 5
	defaultHTTPTimeout     = 30 * time.Second
)

var (
	productionAPIHosts   = []string{"api.github.com"}
	productionAssetHosts = []string{
		"github.com",
		"objects.githubusercontent.com",
		"release-assets.githubusercontent.com",
	}
	repoSlugPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]*/[A-Za-z0-9][A-Za-z0-9._-]*$`)
)

// Client performs bounded fixed-version signed download, confined role-selective
// staging, and read-only advisory update checks using the shared release verifier.
//
// A fixed release tag URL (`/releases/download/<tag>/<asset>`) is treated solely
// as version addressing, NEVER as proof of immutability: cryptographic Ed25519
// SSHSIG verification over the manifest + exact archive/binary/skill SHA-256
// checks authenticate all content before anything is staged.
//
// Client never executes downloaded binaries and never falls back to unsigned
// downloads or source builds after a verification failure.
//
// Production transport/TLS verification and redirect guarantees are constructed
// and retained internally by Client; external callers cannot inject an arbitrary
// http.Client or http.RoundTripper to weaken TLS or redirect enforcement.
type Client struct {
	Repo            string
	APIBaseURL      string
	DownloadBaseURL string
	Keys            []TrustedKey
	HTTPTimeout     time.Duration
	Now             func() time.Time
	GOOS            string
	GOARCH          string
	ArchiveLimits   ArchiveLimits

	// Retained validated production transport (constructed once with TLS >= 1.2
	// and full certificate verification; never mutated or bypassed in production).
	transportOnce sync.Once
	prodTransport *http.Transport

	// Package-private test hooks for isolated loopback unit tests only.
	allowTestOnly     bool
	allowLoopbackHTTP bool
	testTransport     http.RoundTripper
	codesignRunner    func(ctx context.Context, name string, args ...string) ([]byte, error)
}

func newProductionTransport() *http.Transport {
	return &http.Transport{
		Proxy: http.ProxyFromEnvironment,
		TLSClientConfig: &tls.Config{
			MinVersion:         tls.VersionTLS12,
			InsecureSkipVerify: false,
		},
		DialContext: (&net.Dialer{
			Timeout:   10 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		TLSHandshakeTimeout:   10 * time.Second,
		ResponseHeaderTimeout: 15 * time.Second,
		ForceAttemptHTTP2:     true,
	}
}

// DefaultClient returns the fail-closed production release verifier client with
// its validated production TLS transport constructed and retained up front.
// With intentionally empty TrustedKeys, production verification fails closed
// with ErrNoTrustedKeys.
func DefaultClient() *Client {
	c := &Client{
		Repo:            DefaultRepo,
		APIBaseURL:      DefaultAPIBaseURL,
		DownloadBaseURL: DefaultDownloadBaseURL,
		Keys:            slices.Clone(TrustedKeys),
		HTTPTimeout:     defaultHTTPTimeout,
		Now:             time.Now,
		GOOS:            runtime.GOOS,
		GOARCH:          runtime.GOARCH,
	}
	c.initProductionTransport()
	return c
}

func (c *Client) initProductionTransport() {
	c.transportOnce.Do(func() {
		c.prodTransport = newProductionTransport()
	})
}

func (c *Client) effectiveTransport() http.RoundTripper {
	if c.testTransport != nil {
		return c.testTransport
	}
	c.initProductionTransport()
	return c.prodTransport
}

// VerifiedManifest bundles a cryptographically verified manifest with its
// exact digest, selected platform target, and signing key result.
type VerifiedManifest struct {
	Manifest       Manifest
	ManifestSHA256 string // "sha256:<64-hex>"
	Target         TargetAsset
	Signature      VerifySignatureResult
	RawManifest    []byte
}

// ManifestFetchOptions configures fetching and verifying a signed manifest.
type ManifestFetchOptions struct {
	// Tag names an explicit fixed release tag (e.g. "v0.2.0"). When empty, the
	// client resolves the latest stable release tag first and constructs fixed
	// tag URLs from it.
	Tag                string
	CurrentVersion     string
	AntiDowngradeFloor string
	AllowDowngrade     bool
}

// StageRequest configures bounded download and confined role-selective staging
// into a fresh destination directory (published via one atomic os.Rename).
type StageRequest struct {
	Tag                string
	CurrentVersion     string
	AntiDowngradeFloor string
	AllowDowngrade     bool
	// Role selects which executables to stage: "control-plane" (or "legacy-plain")
	// stages all 4 binaries + skill; "join" stages ONLY wefty + wefty-agent + skill.
	Role string
	// StageDir must be a fresh (non-existent) subdirectory path whose parent
	// directory ALREADY exists as a directory (DownloadAndStage never creates
	// missing parent directories). On success, StageDir is published via
	// race-safe no-replace directory promotion and contains bin/<role-binaries>
	// (0755) and skills/wefty/SKILL.md (0644). On any failure or if StageDir
	// already exists (including an empty directory), StageDir is left untouched.
	StageDir string
}

// StagedRelease describes a verified release atomically staged into StageDir.
type StagedRelease struct {
	Verified      VerifiedManifest
	Role          string
	StageDir      string
	BinariesDir   string
	SkillsDir     string
	BinaryDigests map[string]string // name -> "sha256:<hex>"
	SkillDigest   string            // "sha256:<hex>"
}

// UpdateState classifies the read-only advisory update check outcome.
type UpdateState string

const (
	UpdateStateDisabled        UpdateState = "disabled"
	UpdateStateUnverified      UpdateState = "unverified"
	UpdateStateNonReleaseBuild UpdateState = "non_release_build"
	UpdateStateAheadOfLatest   UpdateState = "ahead_of_latest"
	UpdateStateUpToDate        UpdateState = "up_to_date"
	UpdateStateUpdateAvailable UpdateState = "update_available"
)

// UpdateCheckRequest configures a read-only advisory update check.
type UpdateCheckRequest struct {
	CurrentVersion string
	Disabled       bool
}

// UpdateCheckResult reports an advisory-only update check result.
// Update checks never download binary archives and never mutate local state.
type UpdateCheckResult struct {
	State          UpdateState `json:"state"`
	CurrentVersion string      `json:"current_version,omitempty"`
	LatestVersion  string      `json:"latest_version,omitempty"`
	SigningKeyID   string      `json:"signing_key_id,omitempty"`
	RetiringNotice string      `json:"retiring_notice,omitempty"`
	Reason         string      `json:"reason,omitempty"`
	CheckedAt      time.Time   `json:"checked_at"`
}

type githubLatestRelease struct {
	TagName    string `json:"tag_name"`
	Draft      bool   `json:"draft"`
	Prerelease bool   `json:"prerelease"`
}

func (c *Client) effectiveRepo() (string, error) {
	repo := c.Repo
	if repo == "" {
		repo = DefaultRepo
	}
	if !repoSlugPattern.MatchString(repo) {
		return "", fmt.Errorf("%w: invalid repository slug %q", ErrManifestInvalid, repo)
	}
	owner, name, _ := strings.Cut(repo, "/")
	if owner == "." || owner == ".." || name == "." || name == ".." {
		return "", fmt.Errorf("%w: invalid repository slug %q", ErrManifestInvalid, repo)
	}
	return repo, nil
}

func (c *Client) effectiveAPIBase() string {
	if c.APIBaseURL != "" {
		return strings.TrimRight(c.APIBaseURL, "/")
	}
	return DefaultAPIBaseURL
}

func (c *Client) effectiveDownloadBase() string {
	if c.DownloadBaseURL != "" {
		return strings.TrimRight(c.DownloadBaseURL, "/")
	}
	return DefaultDownloadBaseURL
}

func (c *Client) effectivePlatform() (string, string) {
	goos := c.GOOS
	if goos == "" {
		goos = runtime.GOOS
	}
	goarch := c.GOARCH
	if goarch == "" {
		goarch = runtime.GOARCH
	}
	return goos, goarch
}

func (c *Client) now() time.Time {
	if c.Now != nil {
		return c.Now()
	}
	return time.Now()
}

func (c *Client) effectiveArchiveLimits() ArchiveLimits {
	return c.ArchiveLimits.WithDefaults()
}

// ValidateURL enforces HTTPS and strict host allowlists for API or asset URLs.
func (c *Client) ValidateURL(rawURL string, apiEndpoint bool) error {
	parsed, err := url.Parse(rawURL)
	if err != nil {
		return fmt.Errorf("%w: invalid URL %q: %v", ErrURLNotAllowed, rawURL, err)
	}
	host := strings.ToLower(parsed.Hostname())
	if host == "" {
		return fmt.Errorf("%w: URL %q has empty host", ErrURLNotAllowed, rawURL)
	}
	if parsed.User != nil {
		return fmt.Errorf("%w: URL %q must not contain embedded userinfo", ErrURLNotAllowed, rawURL)
	}
	if c.allowLoopbackHTTP && parsed.Scheme == "http" && isLoopbackHost(host) {
		return nil
	}
	if parsed.Scheme != "https" {
		return fmt.Errorf("%w: refusing non-HTTPS URL scheme %q for %s", ErrURLNotAllowed, parsed.Scheme, rawURL)
	}
	allowed := productionAssetHosts
	if apiEndpoint {
		allowed = productionAPIHosts
	}
	if !slices.Contains(allowed, host) {
		return fmt.Errorf("%w: refusing untrusted host %q in URL %s", ErrURLNotAllowed, host, rawURL)
	}
	return nil
}

func isLoopbackHost(host string) bool {
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

func (c *Client) httpClient(apiEndpoint bool) *http.Client {
	timeout := c.HTTPTimeout
	if timeout <= 0 {
		timeout = defaultHTTPTimeout
	}
	return &http.Client{
		Transport: c.effectiveTransport(),
		Timeout:   timeout,
		Jar:       nil, // Never persist or propagate cookies across requests or redirects.
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) >= maxRedirects {
				return fmt.Errorf("%w: too many redirects (%d)", ErrRedirectBlocked, len(via))
			}
			if err := c.ValidateURL(req.URL.String(), apiEndpoint); err != nil {
				return fmt.Errorf("%w: %v", ErrRedirectBlocked, err)
			}
			// Never propagate credentials or cookies across redirect hops.
			req.Header.Del("Authorization")
			req.Header.Del("Cookie")
			req.Header.Del("Proxy-Authorization")
			return nil
		},
	}
}

func (c *Client) fetchBounded(ctx context.Context, rawURL string, apiEndpoint bool, accept string, limit int64, kind string, limitSentinel error) ([]byte, error) {
	if err := c.ValidateURL(rawURL, apiEndpoint); err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrDownloadFailed, err)
	}
	req.Header.Set("User-Agent", "wefty-release-verifier")
	if accept != "" {
		req.Header.Set("Accept", accept)
	}
	resp, err := c.httpClient(apiEndpoint).Do(req)
	if err != nil {
		if errors.Is(err, ErrRedirectBlocked) || errors.Is(err, ErrURLNotAllowed) {
			return nil, err
		}
		return nil, fmt.Errorf("%w: %v", ErrDownloadFailed, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("%w: HTTP %d from %s", ErrDownloadFailed, resp.StatusCode, rawURL)
	}
	limited := newStrictLimitReader(resp.Body, limit, kind, limitSentinel)
	data, err := io.ReadAll(limited)
	if err != nil {
		if limitSentinel != nil && errors.Is(err, limitSentinel) {
			return nil, err
		}
		return nil, fmt.Errorf("%w: read %s: %v", ErrDownloadFailed, kind, err)
	}
	return data, nil
}

// ResolveLatestStableTag queries the GitHub Releases API to discover the latest
// non-draft, non-prerelease tag name. It never returns a mutable download URL.
func (c *Client) ResolveLatestStableTag(ctx context.Context) (string, error) {
	repo, err := c.effectiveRepo()
	if err != nil {
		return "", err
	}
	latestURL := c.effectiveAPIBase() + "/repos/" + repo + "/releases/latest"
	payload, err := c.fetchBounded(ctx, latestURL, true, "application/vnd.github+json", maxLatestResponseBytes, "latest release metadata", ErrDownloadFailed)
	if err != nil {
		return "", err
	}
	var rel githubLatestRelease
	if err := json.Unmarshal(payload, &rel); err != nil {
		return "", fmt.Errorf("%w: parse latest release response: %v", ErrManifestInvalid, err)
	}
	if rel.Draft {
		return "", fmt.Errorf("%w: latest release metadata returned a draft release", ErrManifestInvalid)
	}
	if rel.Prerelease && !c.allowTestOnly {
		return "", fmt.Errorf("%w: latest release %q is marked prerelease", ErrManifestInvalid, rel.TagName)
	}
	_, channel, err := parseReleaseTag(rel.TagName, c.allowTestOnly)
	if err != nil {
		return "", err
	}
	if channel != "stable" && !c.allowTestOnly {
		return "", fmt.Errorf("%w: latest release %q is not a stable SemVer tag", ErrManifestInvalid, rel.TagName)
	}
	return rel.TagName, nil
}

// FetchAndVerifyManifest fetches the manifest and detached signature for a fixed
// tag (or resolves the latest stable tag when opts.Tag == ""), verifies the
// Ed25519 SSHSIG signature FIRST, and validates all manifest invariants.
func (c *Client) FetchAndVerifyManifest(ctx context.Context, opts ManifestFetchOptions) (VerifiedManifest, error) {
	repo, err := c.effectiveRepo()
	if err != nil {
		return VerifiedManifest{}, err
	}
	if len(c.Keys) == 0 {
		return VerifiedManifest{}, ErrNoTrustedKeys
	}
	goos, goarch := c.effectivePlatform()
	if !IsSupportedPlatform(goos, goarch) {
		return VerifiedManifest{}, fmt.Errorf("%w: %s/%s", ErrUnsupportedPlatform, goos, goarch)
	}

	tag := opts.Tag
	requireStable := false
	if tag == "" {
		resolved, err := c.ResolveLatestStableTag(ctx)
		if err != nil {
			return VerifiedManifest{}, err
		}
		tag = resolved
		requireStable = !c.allowTestOnly
	} else {
		if _, _, err := parseReleaseTag(tag, c.allowTestOnly); err != nil {
			return VerifiedManifest{}, err
		}
	}

	manifestURL := FixedTagAssetURL(c.effectiveDownloadBase(), tag, ManifestFilename)
	sigURL := FixedTagAssetURL(c.effectiveDownloadBase(), tag, ManifestSignatureFilename)

	rawManifest, err := c.fetchBounded(ctx, manifestURL, false, "application/json", MaxManifestBytes, "release manifest", ErrManifestInvalid)
	if err != nil {
		return VerifiedManifest{}, err
	}
	rawSig, err := c.fetchBounded(ctx, sigURL, false, "application/octet-stream", MaxSignatureBytes, "release manifest signature", ErrSignatureInvalid)
	if err != nil {
		return VerifiedManifest{}, err
	}

	manifest, err := ParseManifestStrictly(rawManifest)
	if err != nil {
		return VerifiedManifest{}, err
	}
	sigResult, err := VerifySSHSig(rawManifest, rawSig, c.Keys, manifest.KeyID, c.now())
	if err != nil {
		return VerifiedManifest{}, err
	}

	target, err := ValidateManifest(manifest, ManifestValidationOptions{
		ExpectedRepo:       repo,
		ExpectedTag:        tag,
		DownloadBaseURL:    c.effectiveDownloadBase(),
		RequireStable:      requireStable,
		AllowTestOnly:      c.allowTestOnly,
		CurrentVersion:     opts.CurrentVersion,
		AntiDowngradeFloor: opts.AntiDowngradeFloor,
		AllowDowngrade:     opts.AllowDowngrade,
		GOOS:               goos,
		GOARCH:             goarch,
	})
	if err != nil {
		return VerifiedManifest{}, err
	}

	sum := sha256.Sum256(rawManifest)
	return VerifiedManifest{
		Manifest:       manifest,
		ManifestSHA256: "sha256:" + hex.EncodeToString(sum[:]),
		Target:         target,
		Signature:      sigResult,
		RawManifest:    rawManifest,
	}, nil
}

// CheckForUpdate runs a read-only advisory update check using signed manifest
// metadata only. It never downloads release tarballs, never mutates local state,
// and never auto-upgrades. Any offline/network/verification error reports
// UpdateStateUnverified (never UpdateStateUpToDate).
func (c *Client) CheckForUpdate(ctx context.Context, req UpdateCheckRequest) UpdateCheckResult {
	checkedAt := c.now().UTC()
	if req.Disabled {
		return UpdateCheckResult{
			State:          UpdateStateDisabled,
			CurrentVersion: req.CurrentVersion,
			Reason:         "update check disabled",
			CheckedAt:      checkedAt,
		}
	}
	if len(c.Keys) == 0 {
		return UpdateCheckResult{
			State:          UpdateStateUnverified,
			CurrentVersion: req.CurrentVersion,
			Reason:         ErrNoTrustedKeys.Error(),
			CheckedAt:      checkedAt,
		}
	}
	if req.CurrentVersion != "" {
		if _, _, err := parseReleaseTag(req.CurrentVersion, c.allowTestOnly); errors.Is(err, ErrVersionOutOfRange) {
			return UpdateCheckResult{
				State:          UpdateStateUnverified,
				CurrentVersion: req.CurrentVersion,
				Reason:         err.Error(),
				CheckedAt:      checkedAt,
			}
		}
	}
	verified, err := c.FetchAndVerifyManifest(ctx, ManifestFetchOptions{
		AllowDowngrade: true, // advisory check classifies ahead_of_latest explicitly
	})
	if err != nil {
		return UpdateCheckResult{
			State:          UpdateStateUnverified,
			CurrentVersion: req.CurrentVersion,
			Reason:         err.Error(),
			CheckedAt:      checkedAt,
		}
	}

	res := UpdateCheckResult{
		CurrentVersion: req.CurrentVersion,
		LatestVersion:  verified.Manifest.Version,
		SigningKeyID:   verified.Signature.Key.ID,
		RetiringNotice: verified.Signature.RetiringNotice,
		CheckedAt:      checkedAt,
	}
	if req.CurrentVersion == "" {
		res.State = UpdateStateNonReleaseBuild
		return res
	}
	cmp, err := CompareReleaseTags(req.CurrentVersion, verified.Manifest.Version, c.allowTestOnly)
	if err != nil {
		if errors.Is(err, ErrVersionOutOfRange) {
			res.State = UpdateStateUnverified
			res.Reason = err.Error()
			return res
		}
		res.State = UpdateStateNonReleaseBuild
		return res
	}
	switch {
	case cmp < 0:
		res.State = UpdateStateUpdateAvailable
	case cmp == 0:
		res.State = UpdateStateUpToDate
	default:
		res.State = UpdateStateAheadOfLatest
	}
	return res
}

func resolveRoleBinaries(role string) (string, []string, error) {
	switch role {
	case "control-plane", "legacy-plain":
		return role, slices.Clone(RoleBinaries["control-plane"]), nil
	case "join":
		return role, slices.Clone(RoleBinaries["join"]), nil
	default:
		return "", nil, fmt.Errorf("%w: unsupported staging role %q (want control-plane, legacy-plain, or join)", ErrManifestInvalid, role)
	}
}

// DownloadAndStage verifies the signed manifest, downloads and verifies the
// platform tarball (size + SHA-256) BEFORE decompression/extraction, extracts
// ONLY the requested role's binaries and skill through the shared OpenBoundedTarGz
// walker into confined os.OpenRoot staging, verifies inner digests, Mach-O/ELF
// headers, and macOS codesign (when apple_notarized is true), and atomically
// publishes StageDir via one same-filesystem os.Rename.
//
// StageDir must not already exist (refused with ErrStageExists and zero writes).
// Any verification failure removes all temporary staging files and leaves
// existing state completely untouched.
func (c *Client) DownloadAndStage(ctx context.Context, req StageRequest) (StagedRelease, error) {
	role, requiredBins, err := resolveRoleBinaries(req.Role)
	if err != nil {
		return StagedRelease{}, err
	}
	if strings.TrimSpace(req.StageDir) == "" {
		return StagedRelease{}, fmt.Errorf("%w: staging destination must not be empty", ErrManifestInvalid)
	}
	stageDest := filepath.Clean(req.StageDir)
	if stageDest == "." || stageDest == string(filepath.Separator) {
		return StagedRelease{}, fmt.Errorf("%w: staging destination %q must be a fresh subdirectory path", ErrManifestInvalid, req.StageDir)
	}
	parentDir := filepath.Dir(stageDest)
	parentInfo, err := os.Stat(parentDir)
	if err != nil {
		return StagedRelease{}, fmt.Errorf("staging parent directory %s: %w", parentDir, err)
	}
	if !parentInfo.IsDir() {
		return StagedRelease{}, fmt.Errorf("%w: staging parent %s is not a directory", ErrManifestInvalid, parentDir)
	}
	if _, err := os.Lstat(stageDest); err == nil {
		return StagedRelease{}, fmt.Errorf("%w: %s", ErrStageExists, stageDest)
	} else if !errors.Is(err, os.ErrNotExist) {
		return StagedRelease{}, err
	}

	// Verify signed manifest FIRST before creating any scratch directory or downloading tarball.
	verified, err := c.FetchAndVerifyManifest(ctx, ManifestFetchOptions{
		Tag:                req.Tag,
		CurrentVersion:     req.CurrentVersion,
		AntiDowngradeFloor: req.AntiDowngradeFloor,
		AllowDowngrade:     req.AllowDowngrade,
	})
	if err != nil {
		return StagedRelease{}, err
	}

	workRoot, err := os.MkdirTemp(parentDir, ".wefty-stage-*")
	if err != nil {
		return StagedRelease{}, err
	}
	defer os.RemoveAll(workRoot)

	archivePath := filepath.Join(workRoot, "release.tar.gz")
	if err := c.downloadAndVerifyArchive(ctx, verified.Target, archivePath); err != nil {
		return StagedRelease{}, err
	}

	stageOut := filepath.Join(workRoot, "out")
	binDir := filepath.Join(stageOut, "bin")
	skillDir := filepath.Join(stageOut, "skills")
	for _, d := range []string{stageOut, binDir, skillDir} {
		if err := os.Mkdir(d, 0o700); err != nil {
			return StagedRelease{}, err
		}
	}

	binaryDigests, skillDigest, err := c.extractAndVerifyConfined(ctx, archivePath, verified, role, requiredBins, binDir, skillDir)
	if err != nil {
		return StagedRelease{}, err
	}

	// Atomically publish the verified staged output set via race-safe no-replace
	// promotion (refuses replacing even an existing empty directory).
	if err := renameDirNoReplace(stageOut, stageDest); err != nil {
		return StagedRelease{}, err
	}

	return StagedRelease{
		Verified:      verified,
		Role:          role,
		StageDir:      stageDest,
		BinariesDir:   filepath.Join(stageDest, "bin"),
		SkillsDir:     filepath.Join(stageDest, "skills"),
		BinaryDigests: binaryDigests,
		SkillDigest:   skillDigest,
	}, nil
}

func (c *Client) downloadAndVerifyArchive(ctx context.Context, target TargetAsset, destPath string) error {
	limits := c.effectiveArchiveLimits()
	if target.Size <= 0 || target.Size > limits.MaxCompressedBytes {
		return fmt.Errorf("%w: archive %s declared size %d exceeds compressed limit (%d bytes)", ErrCompressedLimitExceeded, target.Archive, target.Size, limits.MaxCompressedBytes)
	}
	if err := c.ValidateURL(target.URL, false); err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target.URL, nil)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrDownloadFailed, err)
	}
	req.Header.Set("User-Agent", "wefty-release-verifier")
	resp, err := c.httpClient(false).Do(req)
	if err != nil {
		if errors.Is(err, ErrRedirectBlocked) || errors.Is(err, ErrURLNotAllowed) {
			return err
		}
		return fmt.Errorf("%w: download archive %s: %v", ErrDownloadFailed, target.Archive, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("%w: download archive %s: HTTP %d", ErrDownloadFailed, target.Archive, resp.StatusCode)
	}

	f, err := os.OpenFile(destPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	defer func() {
		if f != nil {
			_ = f.Close()
		}
	}()

	archiveCap := min(limits.MaxCompressedBytes, target.Size)
	hasher := sha256.New()
	limitedBody := newStrictLimitReader(resp.Body, archiveCap, "compressed archive", ErrCompressedLimitExceeded)
	written, copyErr := io.Copy(io.MultiWriter(f, hasher), limitedBody)
	closeErr := f.Close()
	f = nil
	if copyErr != nil {
		if errors.Is(copyErr, ErrCompressedLimitExceeded) {
			return copyErr
		}
		return fmt.Errorf("%w: read archive %s: %v", ErrDownloadFailed, target.Archive, copyErr)
	}
	if closeErr != nil {
		return closeErr
	}
	if written != target.Size {
		return fmt.Errorf("%w: archive %s byte size %d does not match manifest %d", ErrDigestMismatch, target.Archive, written, target.Size)
	}
	gotHash := hex.EncodeToString(hasher.Sum(nil))
	if gotHash != target.SHA256 {
		return fmt.Errorf("%w: archive %s SHA-256 %s does not match manifest %s", ErrDigestMismatch, target.Archive, gotHash, target.SHA256)
	}
	return nil
}

func (c *Client) extractAndVerifyConfined(ctx context.Context, archivePath string, verified VerifiedManifest, role string, requiredBins []string, binDir, skillDir string) (map[string]string, string, error) {
	limits := c.effectiveArchiveLimits()
	archiveLimit := limits
	if verified.Target.Size > 0 && verified.Target.Size < archiveLimit.MaxCompressedBytes {
		archiveLimit.MaxCompressedBytes = verified.Target.Size
	}

	f, _, _, err := OpenBoundedRegularFile(archivePath, archiveLimit.MaxCompressedBytes, "compressed archive", ErrCompressedLimitExceeded)
	if err != nil {
		return nil, "", err
	}
	defer f.Close()

	archiveHasher := sha256.New()
	btg, err := OpenBoundedTarGz(io.TeeReader(f, archiveHasher), archiveLimit)
	if err != nil {
		return nil, "", err
	}
	defer btg.Close()

	binRoot, err := os.OpenRoot(binDir)
	if err != nil {
		return nil, "", err
	}
	defer binRoot.Close()

	skillRoot, err := os.OpenRoot(skillDir)
	if err != nil {
		return nil, "", err
	}
	defer skillRoot.Close()

	goos, goarch := c.effectivePlatform()
	insp, err := walkBoundedTarGz(btg, goos, goarch, &confinedExtractSink{
		binRoot:      binRoot,
		skillRoot:    skillRoot,
		requiredBins: requiredBins,
	})
	if err != nil {
		return nil, "", err
	}
	insp.ArchiveDigest = FileDigest{
		SHA256: hex.EncodeToString(archiveHasher.Sum(nil)),
		Size:   btg.CompressedBytesRead(),
	}
	if err := VerifyArchiveAgainstTarget(insp, verified.Manifest, verified.Target); err != nil {
		return nil, "", err
	}

	extractedBins := make(map[string]string, len(requiredBins))
	for _, binName := range requiredBins {
		fd, ok := insp.Binaries[binName]
		if !ok {
			return nil, "", fmt.Errorf("%w: bin/%s", ErrMissingArchiveEntry, binName)
		}
		extractedBins[binName] = "sha256:" + fd.SHA256
		if goos == "darwin" && verified.Target.AppleNotarized {
			binPath := filepath.Join(binDir, binName)
			if err := c.verifyMacCodesign(ctx, binPath, verified.Target.AppleTeamID); err != nil {
				return nil, "", fmt.Errorf("binary %s: %w", binName, err)
			}
		}
	}
	if role == "join" {
		for _, forbidden := range []string{"wefty-l1", "wefty-l3"} {
			if _, err := os.Lstat(filepath.Join(binDir, forbidden)); !os.IsNotExist(err) {
				return nil, "", fmt.Errorf("%w: join staging unexpectedly contains %s", ErrUnexpectedArchiveEntry, forbidden)
			}
		}
	}
	return extractedBins, "sha256:" + insp.Skill.SHA256, nil
}

func (c *Client) verifyMacCodesign(ctx context.Context, binPath, expectedTeamID string) error {
	run := c.codesignRunner
	if run == nil {
		run = func(ctx context.Context, name string, args ...string) ([]byte, error) {
			cmd := exec.CommandContext(ctx, name, args...)
			return cmd.CombinedOutput()
		}
	}
	if out, err := run(ctx, "/usr/bin/codesign", "--verify", "--strict", binPath); err != nil {
		return fmt.Errorf("%w: codesign --verify failed: %v: %s", ErrCodesignInvalid, err, strings.TrimSpace(string(out)))
	}
	out, err := run(ctx, "/usr/bin/codesign", "-dvv", binPath)
	if err != nil {
		return fmt.Errorf("%w: codesign -dvv failed: %v: %s", ErrCodesignInvalid, err, strings.TrimSpace(string(out)))
	}
	scanner := bufio.NewScanner(strings.NewReader(string(out)))
	foundTeam := ""
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if strings.HasPrefix(line, "TeamIdentifier=") {
			foundTeam = strings.TrimPrefix(line, "TeamIdentifier=")
			break
		}
	}
	if foundTeam == "" || foundTeam != expectedTeamID {
		return fmt.Errorf("%w: TeamIdentifier %q does not match expected %q", ErrCodesignInvalid, foundTeam, expectedTeamID)
	}
	return nil
}
