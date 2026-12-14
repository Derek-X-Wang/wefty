package releaseverify

import (
	"archive/tar"
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"debug/elf"
	"debug/macho"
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
	"path"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"time"
)

const (
	maxLatestResponseBytes = 1 << 20   // 1 MiB
	maxManifestBytes       = 256 << 10 // 256 KiB
	maxSignatureBytes      = 16 << 10  // 16 KiB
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
)

var allowedArchiveFiles = map[string]bool{
	"bin/wefty":             true,
	"bin/wefty-l1":          true,
	"bin/wefty-l3":          true,
	"bin/wefty-agent":       true,
	"skills/wefty/SKILL.md": true,
	"LICENSE":               true,
	"README.md":             true,
}

var allowedArchiveDirs = map[string]bool{
	"bin":          true,
	"skills":       true,
	"skills/wefty": true,
}

// AllowedArchiveFile reports whether canonical relative path p is permitted in
// a Wefty release archive.
func AllowedArchiveFile(p string) bool {
	return allowedArchiveFiles[p]
}

// AllowedArchiveDir reports whether canonical relative directory path p is
// permitted in a Wefty release archive.
func AllowedArchiveDir(p string) bool {
	return allowedArchiveDirs[p]
}

// ValidateArchiveEntryPath validates and normalizes a tar header path, refusing
// absolute paths, traversals, backslashes, NUL bytes, and non-canonical forms.
func ValidateArchiveEntryPath(raw string, isDir bool) (string, error) {
	return validateArchiveEntryPath(raw, isDir)
}

// Client downloads and cryptographically verifies Wefty GitHub Releases.
//
// In production, construct via DefaultClient() which uses compiled-in
// TrustedKeys, HTTPS-only GitHub hosts, and rejects test_only manifests.
type Client struct {
	Repo            string
	APIBaseURL      string
	DownloadBaseURL string
	Keys            []TrustedKey
	HTTPClient      *http.Client
	Now             func() time.Time
	GOOS            string
	GOARCH          string

	// Test-only hooks (never exposed as CLI flags on production wefty).
	AllowTestOnly       bool
	AllowLoopbackHTTP   bool
	SkipExecHeaderCheck bool
	ArchiveLimits       ArchiveLimits
	CodesignRunner      func(ctx context.Context, name string, args ...string) ([]byte, error)
}

// DefaultClient returns the fail-closed production release verifier client.
func DefaultClient() *Client {
	return &Client{
		Repo:            DefaultRepo,
		APIBaseURL:      DefaultAPIBaseURL,
		DownloadBaseURL: DefaultDownloadBaseURL,
		Keys:            slices.Clone(TrustedKeys),
		Now:             time.Now,
		GOOS:            runtime.GOOS,
		GOARCH:          runtime.GOARCH,
	}
}

// VerifiedManifest bundles a verified manifest with its digest and signing key.
type VerifiedManifest struct {
	Manifest       Manifest
	ManifestSHA256 string // "sha256:<64-hex>"
	Target         TargetAsset
	Signature      VerifySignatureResult
	RawManifest    []byte
}

// StageRequest configures downloading and staging a verified release into a
// confined temporary directory.
type StageRequest struct {
	// Tag names an explicit fixed release tag (e.g. "v0.2.0"). When empty, the
	// client discovers the latest stable release tag first and then fetches all
	// assets from that fixed tag's download URL.
	Tag string
	// CurrentVersion, when a valid release tag, prevents rollback unless
	// AllowDowngrade is true.
	CurrentVersion string
	AllowDowngrade bool
	// RequiredBinaries lists which role executables to stage (e.g. all 4 for
	// control-plane/legacy-plain, or ["wefty", "wefty-agent"] for join).
	RequiredBinaries []string
	// BinariesDir receives the verified role executables (mode 0755).
	BinariesDir string
	// SkillsDir receives the verified skills tree (skills/wefty/SKILL.md -> <SkillsDir>/wefty/SKILL.md).
	SkillsDir string
	// WorkDir receives the temporary downloaded tarball for verification before extraction.
	WorkDir string
}

// StagedRelease describes a release verified and staged into confined directories.
type StagedRelease struct {
	Verified      VerifiedManifest
	BinaryDigests map[string]string // name -> "sha256:<hex>"
	SkillDigest   string            // "sha256:<hex>"
}

type githubLatestRelease struct {
	TagName    string `json:"tag_name"`
	Draft      bool   `json:"draft"`
	Prerelease bool   `json:"prerelease"`
}

func (c *Client) effectiveRepo() string {
	if c.Repo != "" {
		return c.Repo
	}
	return DefaultRepo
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

// ValidateURL checks scheme and host allowlist for an API or asset download URL.
func (c *Client) ValidateURL(rawURL string, apiEndpoint bool) error {
	parsed, err := url.Parse(rawURL)
	if err != nil {
		return fmt.Errorf("invalid URL %q: %w", rawURL, err)
	}
	host := strings.ToLower(parsed.Hostname())
	if host == "" {
		return fmt.Errorf("URL %q has empty host", rawURL)
	}
	if parsed.User != nil {
		return fmt.Errorf("URL %q must not contain embedded userinfo", rawURL)
	}
	if c.AllowLoopbackHTTP && parsed.Scheme == "http" && isLoopbackHost(host) {
		return nil
	}
	if parsed.Scheme != "https" {
		return fmt.Errorf("refusing non-HTTPS URL scheme %q for %s", parsed.Scheme, rawURL)
	}
	allowed := productionAssetHosts
	if apiEndpoint {
		allowed = productionAPIHosts
	}
	if !slices.Contains(allowed, host) {
		return fmt.Errorf("refusing untrusted host %q in URL %s", host, rawURL)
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
	var baseTransport http.RoundTripper
	timeout := defaultHTTPTimeout
	if c.HTTPClient != nil {
		baseTransport = c.HTTPClient.Transport
		if c.HTTPClient.Timeout > 0 {
			timeout = c.HTTPClient.Timeout
		}
	}
	if baseTransport == nil {
		baseTransport = &http.Transport{
			Proxy: http.ProxyFromEnvironment,
			TLSClientConfig: &tls.Config{
				MinVersion: tls.VersionTLS12,
			},
			DialContext: (&net.Dialer{
				Timeout:   10 * time.Second,
				KeepAlive: 30 * time.Second,
			}).DialContext,
			TLSHandshakeTimeout:   10 * time.Second,
			ResponseHeaderTimeout: 15 * time.Second,
		}
	}
	return &http.Client{
		Transport: baseTransport,
		Timeout:   timeout,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) >= maxRedirects {
				return fmt.Errorf("too many redirects (%d)", len(via))
			}
			if err := c.ValidateURL(req.URL.String(), apiEndpoint); err != nil {
				return fmt.Errorf("redirect blocked: %w", err)
			}
			return nil
		},
	}
}

func (c *Client) fetchBounded(ctx context.Context, rawURL string, apiEndpoint bool, accept string, limit int64) ([]byte, error) {
	if err := c.ValidateURL(rawURL, apiEndpoint); err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("User-Agent", "wefty-release-verifier")
	if accept != "" {
		req.Header.Set("Accept", accept)
	}
	resp, err := c.httpClient(apiEndpoint).Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("HTTP %d from %s", resp.StatusCode, rawURL)
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > limit {
		return nil, fmt.Errorf("response from %s exceeded limit of %d bytes", rawURL, limit)
	}
	return data, nil
}

// ResolveLatestStableTag queries the GitHub Releases API to discover the latest
// non-draft, non-prerelease tag name. It never returns a mutable download URL.
func (c *Client) ResolveLatestStableTag(ctx context.Context) (string, error) {
	latestURL := c.effectiveAPIBase() + "/repos/" + c.effectiveRepo() + "/releases/latest"
	payload, err := c.fetchBounded(ctx, latestURL, true, "application/vnd.github+json", maxLatestResponseBytes)
	if err != nil {
		return "", fmt.Errorf("discover latest release: %w", err)
	}
	var rel githubLatestRelease
	if err := json.Unmarshal(payload, &rel); err != nil {
		return "", fmt.Errorf("parse latest release response: %w", err)
	}
	if rel.Draft {
		return "", errors.New("latest release metadata unexpectedly returned a draft release")
	}
	if rel.Prerelease && !c.AllowTestOnly {
		return "", fmt.Errorf("latest release %q is marked prerelease", rel.TagName)
	}
	_, channel, err := parseReleaseTag(rel.TagName, c.AllowTestOnly)
	if err != nil {
		return "", fmt.Errorf("latest release tag invalid: %w", err)
	}
	if channel != "stable" && !c.AllowTestOnly {
		return "", fmt.Errorf("latest release %q is not a stable SemVer tag", rel.TagName)
	}
	return rel.TagName, nil
}

// FetchAndVerifyManifest fetches the manifest and detached signature for a fixed
// tag (or resolves the latest stable tag when tag == ""), verifies the Ed25519
// SSHSIG signature FIRST, and validates every manifest invariant.
func (c *Client) FetchAndVerifyManifest(ctx context.Context, tag, currentVersion string, allowDowngrade bool) (VerifiedManifest, error) {
	if len(c.Keys) == 0 {
		return VerifiedManifest{}, ErrNoTrustedKeys
	}
	requireStable := false
	if tag == "" {
		resolved, err := c.ResolveLatestStableTag(ctx)
		if err != nil {
			return VerifiedManifest{}, err
		}
		tag = resolved
		requireStable = !c.AllowTestOnly
	} else {
		if _, _, err := parseReleaseTag(tag, c.AllowTestOnly); err != nil {
			return VerifiedManifest{}, err
		}
	}

	manifestURL := FixedTagAssetURL(c.effectiveDownloadBase(), tag, ManifestFilename)
	sigURL := FixedTagAssetURL(c.effectiveDownloadBase(), tag, ManifestSignatureFilename)

	rawManifest, err := c.fetchBounded(ctx, manifestURL, false, "application/json", maxManifestBytes)
	if err != nil {
		return VerifiedManifest{}, fmt.Errorf("fetch release manifest for %s: %w", tag, err)
	}
	rawSig, err := c.fetchBounded(ctx, sigURL, false, "application/octet-stream", maxSignatureBytes)
	if err != nil {
		return VerifiedManifest{}, fmt.Errorf("fetch release manifest signature for %s: %w", tag, err)
	}

	manifest, err := ParseManifestStrictly(rawManifest)
	if err != nil {
		return VerifiedManifest{}, err
	}
	sigResult, err := VerifySSHSig(rawManifest, rawSig, c.Keys, manifest.KeyID, c.now())
	if err != nil {
		return VerifiedManifest{}, err
	}

	goos, goarch := c.effectivePlatform()
	target, err := ValidateManifest(manifest, ManifestValidationOptions{
		ExpectedRepo:    c.effectiveRepo(),
		ExpectedTag:     tag,
		DownloadBaseURL: c.effectiveDownloadBase(),
		RequireStable:   requireStable,
		AllowTestOnly:   c.AllowTestOnly,
		CurrentVersion:  currentVersion,
		AllowDowngrade:  allowDowngrade,
		GOOS:            goos,
		GOARCH:          goarch,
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

// DownloadAndStage verifies the signed manifest, downloads and verifies the
// platform tarball (size + SHA-256) BEFORE extraction, extracts safely into
// confined directories for the selected role binaries, verifies every inner
// binary and skill digest, checks executable headers, and verifies macOS codesign
// when apple_notarized is true.
func (c *Client) DownloadAndStage(ctx context.Context, req StageRequest) (StagedRelease, error) {
	if len(req.RequiredBinaries) == 0 {
		return StagedRelease{}, errors.New("required binaries list must not be empty")
	}
	for _, name := range req.RequiredBinaries {
		if !slices.Contains(AllReleaseBinaries, name) {
			return StagedRelease{}, fmt.Errorf("unknown release binary %q", name)
		}
	}
	if req.BinariesDir == "" || req.SkillsDir == "" || req.WorkDir == "" {
		return StagedRelease{}, errors.New("staging directories must not be empty")
	}

	verified, err := c.FetchAndVerifyManifest(ctx, req.Tag, req.CurrentVersion, req.AllowDowngrade)
	if err != nil {
		return StagedRelease{}, err
	}

	archivePath := filepath.Join(req.WorkDir, "release.tar.gz")
	if err := c.downloadAndVerifyArchive(ctx, verified.Target, archivePath); err != nil {
		return StagedRelease{}, err
	}

	binaryDigests, skillDigest, err := c.extractAndVerifyArchive(ctx, archivePath, verified, req)
	if err != nil {
		return StagedRelease{}, err
	}

	return StagedRelease{
		Verified:      verified,
		BinaryDigests: binaryDigests,
		SkillDigest:   skillDigest,
	}, nil
}

func (c *Client) effectiveArchiveLimits() ArchiveLimits {
	return c.ArchiveLimits.withDefaults()
}

func (c *Client) downloadAndVerifyArchive(ctx context.Context, target TargetAsset, destPath string) error {
	limits := c.effectiveArchiveLimits()
	if target.Size <= 0 || target.Size > limits.MaxCompressedBytes {
		return fmt.Errorf("archive %s declared size %d exceeds compressed limit (%d bytes)", target.Archive, target.Size, limits.MaxCompressedBytes)
	}
	if err := c.ValidateURL(target.URL, false); err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target.URL, nil)
	if err != nil {
		return err
	}
	req.Header.Set("User-Agent", "wefty-release-verifier")
	resp, err := c.httpClient(false).Do(req)
	if err != nil {
		return fmt.Errorf("download archive %s: %w", target.Archive, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("download archive %s: HTTP %d", target.Archive, resp.StatusCode)
	}

	f, err := os.OpenFile(destPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return fmt.Errorf("create staged archive file: %w", err)
	}
	defer func() {
		_ = f.Close()
	}()

	hasher := sha256.New()
	written, copyErr := io.Copy(io.MultiWriter(f, hasher), io.LimitReader(resp.Body, target.Size+1))
	closeErr := f.Close()
	if copyErr != nil {
		return fmt.Errorf("read archive %s: %w", target.Archive, copyErr)
	}
	if closeErr != nil {
		return fmt.Errorf("close staged archive %s: %w", target.Archive, closeErr)
	}
	if written != target.Size {
		return fmt.Errorf("archive %s byte size mismatch: got %d, want %d", target.Archive, written, target.Size)
	}
	gotHash := hex.EncodeToString(hasher.Sum(nil))
	if gotHash != target.SHA256 {
		return fmt.Errorf("archive %s SHA-256 mismatch: got %s, want %s", target.Archive, gotHash, target.SHA256)
	}
	return nil
}

func (c *Client) extractAndVerifyArchive(ctx context.Context, archivePath string, verified VerifiedManifest, req StageRequest) (map[string]string, string, error) {
	limits := c.effectiveArchiveLimits()
	f, err := os.Open(archivePath)
	if err != nil {
		return nil, "", err
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil {
		return nil, "", err
	}
	if !fi.Mode().IsRegular() {
		return nil, "", fmt.Errorf("staged archive %s is not a regular file", archivePath)
	}
	if fi.Size() > limits.MaxCompressedBytes {
		return nil, "", fmt.Errorf("staged archive size %d exceeds compressed limit (%d bytes)", fi.Size(), limits.MaxCompressedBytes)
	}

	btg, err := OpenBoundedTarGz(f, limits)
	if err != nil {
		return nil, "", err
	}
	defer btg.Close()

	binRoot, err := os.OpenRoot(req.BinariesDir)
	if err != nil {
		return nil, "", fmt.Errorf("open binaries staging root: %w", err)
	}
	defer binRoot.Close()

	skillRoot, err := os.OpenRoot(req.SkillsDir)
	if err != nil {
		return nil, "", fmt.Errorf("open skills staging root: %w", err)
	}
	defer skillRoot.Close()

	tr := btg.Tar
	seen := map[string]bool{}
	entryCount := 0
	var totalBytes int64
	extractedBinaries := map[string]string{}
	var skillDigest string

	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, "", fmt.Errorf("read tar entry: %w", err)
		}
		entryCount++
		if entryCount > maxArchiveEntries {
			return nil, "", fmt.Errorf("unsafe archive exceeds maximum entry count (%d)", maxArchiveEntries)
		}
		if hdr.Typeflag == tar.TypeXGlobalHeader || hdr.Typeflag == tar.TypeXHeader {
			continue
		}
		cleanName, err := validateArchiveEntryPath(hdr.Name, hdr.Typeflag == tar.TypeDir)
		if err != nil {
			return nil, "", err
		}
		if seen[cleanName] {
			return nil, "", fmt.Errorf("unsafe archive contains duplicate entry %q", cleanName)
		}
		seen[cleanName] = true

		switch hdr.Typeflag {
		case tar.TypeDir:
			if !allowedArchiveDirs[cleanName] {
				return nil, "", fmt.Errorf("unsafe archive contains unexpected directory %q", cleanName)
			}
			continue
		case tar.TypeReg:
			if !allowedArchiveFiles[cleanName] {
				return nil, "", fmt.Errorf("unsafe archive contains unexpected file %q", cleanName)
			}
		default:
			return nil, "", fmt.Errorf("unsafe archive contains unsupported entry type %q for %q", string(hdr.Typeflag), cleanName)
		}

		if hdr.Size < 0 || hdr.Size > limits.MaxEntryBytes {
			return nil, "", fmt.Errorf("archive entry %q size %d exceeds limit", cleanName, hdr.Size)
		}
		totalBytes += hdr.Size
		if totalBytes > limits.MaxDecompressedBytes {
			return nil, "", fmt.Errorf("archive decompressed size exceeds limit (%d bytes)", limits.MaxDecompressedBytes)
		}

		if strings.HasPrefix(cleanName, "bin/") {
			binName := strings.TrimPrefix(cleanName, "bin/")
			if !slices.Contains(req.RequiredBinaries, binName) {
				// Role isolation: do not stage binaries outside this role's allowlist,
				// but drain bounded bytes to keep parsing all headers for safety checks.
				if _, err := io.Copy(io.Discard, io.LimitReader(tr, hdr.Size+1)); err != nil {
					return nil, "", err
				}
				continue
			}
			expected := verified.Target.Binaries[binName]
			digest, err := writeAndVerifyStagedFile(binRoot, binName, tr, 0o755, expected)
			if err != nil {
				return nil, "", fmt.Errorf("verify extracted binary %s: %w", binName, err)
			}
			extractedBinaries[binName] = "sha256:" + digest
			continue
		}

		if cleanName == SkillArchivePath {
			relSkill := strings.TrimPrefix(cleanName, "skills/")
			if err := skillRoot.MkdirAll(filepath.Dir(filepath.FromSlash(relSkill)), 0o700); err != nil {
				return nil, "", err
			}
			expected := verified.Manifest.Skills[SkillArchivePath]
			digest, err := writeAndVerifyStagedFile(skillRoot, filepath.FromSlash(relSkill), tr, 0o644, expected)
			if err != nil {
				return nil, "", fmt.Errorf("verify extracted skill %s: %w", cleanName, err)
			}
			skillDigest = "sha256:" + digest
			continue
		}

		// LICENSE / README.md: allowed in archive; verify bounded read without staging.
		n, err := io.Copy(io.Discard, io.LimitReader(tr, limits.MaxEntryBytes+1))
		if err != nil {
			return nil, "", err
		}
		if n > limits.MaxEntryBytes {
			return nil, "", fmt.Errorf("archive entry %q exceeded read cap", cleanName)
		}
	}

	if err := btg.VerifyEndOfStream(); err != nil {
		return nil, "", err
	}

	if skillDigest == "" {
		return nil, "", fmt.Errorf("release archive missing required %s", SkillArchivePath)
	}
	goos, goarch := c.effectivePlatform()
	for _, binName := range req.RequiredBinaries {
		if _, ok := extractedBinaries[binName]; !ok {
			return nil, "", fmt.Errorf("release archive missing required binary %s", binName)
		}
		binPath := filepath.Join(req.BinariesDir, binName)
		if !c.SkipExecHeaderCheck {
			if err := VerifyExecutablePlatform(binPath, goos, goarch); err != nil {
				return nil, "", fmt.Errorf("binary %s platform check failed: %w", binName, err)
			}
		}
		if goos == "darwin" && verified.Target.AppleNotarized {
			if err := c.verifyMacCodesign(ctx, binPath, verified.Target.AppleTeamID); err != nil {
				return nil, "", fmt.Errorf("binary %s Apple codesign verification failed: %w", binName, err)
			}
		}
	}
	return extractedBinaries, skillDigest, nil
}

func validateArchiveEntryPath(raw string, isDir bool) (string, error) {
	if raw == "" || strings.Contains(raw, "\\") || strings.ContainsRune(raw, 0) {
		return "", fmt.Errorf("unsafe archive path %q", raw)
	}
	if strings.HasPrefix(raw, "/") {
		return "", fmt.Errorf("unsafe absolute archive path %q", raw)
	}
	trimmed := raw
	if isDir {
		trimmed = strings.TrimSuffix(trimmed, "/")
	}
	if trimmed == "" || trimmed == "." || strings.HasPrefix(trimmed, "./") {
		return "", fmt.Errorf("unsafe archive path %q", raw)
	}
	for _, seg := range strings.Split(trimmed, "/") {
		if seg == "" || seg == "." || seg == ".." {
			return "", fmt.Errorf("unsafe archive path traversal %q", raw)
		}
	}
	cleaned := path.Clean(trimmed)
	if cleaned != trimmed {
		return "", fmt.Errorf("non-canonical archive path %q", raw)
	}
	return cleaned, nil
}

func writeAndVerifyStagedFile(root *os.Root, relPath string, r io.Reader, mode os.FileMode, expected FileDigest) (string, error) {
	out, err := root.OpenFile(relPath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, mode)
	if err != nil {
		return "", err
	}
	hasher := sha256.New()
	written, copyErr := io.Copy(io.MultiWriter(out, hasher), io.LimitReader(r, expected.Size+1))
	closeErr := out.Close()
	if copyErr != nil {
		return "", copyErr
	}
	if closeErr != nil {
		return "", closeErr
	}
	if written != expected.Size {
		return "", fmt.Errorf("size mismatch: got %d, want %d", written, expected.Size)
	}
	gotHash := hex.EncodeToString(hasher.Sum(nil))
	if gotHash != expected.SHA256 {
		return "", fmt.Errorf("SHA-256 mismatch: got %s, want %s", gotHash, expected.SHA256)
	}
	return gotHash, nil
}

// VerifyExecutablePlatform inspects the binary header (Mach-O on darwin, ELF on
// linux) and verifies it matches goos/goarch before executing the binary.
func VerifyExecutablePlatform(binPath, goos, goarch string) error {
	f, err := os.Open(binPath)
	if err != nil {
		return err
	}
	defer f.Close()
	return verifyExecutablePlatformReaderAt(f, goos, goarch)
}

// VerifyExecutablePlatformBytes inspects in-memory executable bytes for the
// expected Mach-O (darwin) or ELF (linux) header matching goos/goarch.
func VerifyExecutablePlatformBytes(data []byte, goos, goarch string) error {
	return verifyExecutablePlatformReaderAt(bytes.NewReader(data), goos, goarch)
}

func verifyExecutablePlatformReaderAt(r io.ReaderAt, goos, goarch string) error {
	switch goos {
	case "darwin":
		var wantCPU macho.Cpu
		switch goarch {
		case "arm64":
			wantCPU = macho.CpuArm64
		case "amd64":
			wantCPU = macho.CpuAmd64
		default:
			return fmt.Errorf("unsupported darwin arch %q", goarch)
		}
		if f, err := macho.NewFile(r); err == nil {
			defer f.Close()
			if f.Cpu != wantCPU {
				return fmt.Errorf("Mach-O CPU %v does not match host %s/%s", f.Cpu, goos, goarch)
			}
			return nil
		}
		if fat, err := macho.NewFatFile(r); err == nil {
			defer fat.Close()
			for _, arch := range fat.Arches {
				if arch.Cpu == wantCPU {
					return nil
				}
			}
			return fmt.Errorf("Mach-O fat binary does not contain arch for %s/%s", goos, goarch)
		}
		return fmt.Errorf("file is not a valid Mach-O executable for %s/%s", goos, goarch)
	case "linux":
		var wantMachine elf.Machine
		switch goarch {
		case "arm64":
			wantMachine = elf.EM_AARCH64
		case "amd64":
			wantMachine = elf.EM_X86_64
		default:
			return fmt.Errorf("unsupported linux arch %q", goarch)
		}
		f, err := elf.NewFile(r)
		if err != nil {
			return fmt.Errorf("file is not a valid ELF executable for %s/%s: %w", goos, goarch, err)
		}
		defer f.Close()
		if f.Class != elf.ELFCLASS64 || f.Machine != wantMachine {
			return fmt.Errorf("ELF header (%v/%v) does not match host %s/%s", f.Class, f.Machine, goos, goarch)
		}
		return nil
	default:
		return fmt.Errorf("unsupported platform %s/%s", goos, goarch)
	}
}

func (c *Client) verifyMacCodesign(ctx context.Context, binPath, expectedTeamID string) error {
	run := c.CodesignRunner
	if run == nil {
		run = func(ctx context.Context, name string, args ...string) ([]byte, error) {
			cmd := exec.CommandContext(ctx, name, args...)
			return cmd.CombinedOutput()
		}
	}
	if out, err := run(ctx, "/usr/bin/codesign", "--verify", "--strict", binPath); err != nil {
		return fmt.Errorf("codesign --verify failed: %w: %s", err, strings.TrimSpace(string(out)))
	}
	out, err := run(ctx, "/usr/bin/codesign", "-dvv", binPath)
	if err != nil {
		return fmt.Errorf("codesign -dvv failed: %w: %s", err, strings.TrimSpace(string(out)))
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
		return fmt.Errorf("codesign TeamIdentifier %q does not match expected %q", foundTeam, expectedTeamID)
	}
	return nil
}
