package releaseverify

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"regexp"
	"sort"
	"strconv"
	"strings"
)

const (
	// DefaultRepo is the canonical GitHub repository slug for Wefty releases.
	DefaultRepo = "Derek-X-Wang/wefty"
	// DefaultDownloadBaseURL is the fixed-version GitHub Release asset base URL.
	// A tag URL alone is not immutable: cryptographic signature verification over
	// the manifest + SHA-256 content hashes authenticates exact bytes and commit,
	// while GitHub tag protection / immutable release settings provide server-side
	// tag immutability.
	DefaultDownloadBaseURL = "https://github.com/Derek-X-Wang/wefty/releases/download"

	// ManifestSchemaVersion is the only accepted manifest schema version.
	ManifestSchemaVersion = 1
	// ManifestFilename is the canonical signed manifest asset name.
	ManifestFilename = "wefty-release-manifest.json"
	// ManifestSignatureFilename is the detached SSHSIG signature asset name.
	ManifestSignatureFilename = "wefty-release-manifest.json.sig"
	// SHA256SumsFilename is the canonical sorted checksums file name.
	SHA256SumsFilename = "SHA256SUMS"
	// SkillArchivePath is the canonical skill file path inside release tarballs.
	SkillArchivePath = "skills/wefty/SKILL.md"
	// MaxSemVerComponent is the maximum supported numeric SemVer component value.
	// Bounding to math.MaxInt32 guarantees overflow-free parsing and comparison
	// across all supported architectures.
	MaxSemVerComponent = math.MaxInt32
)

// AllReleaseBinaries are the 4 executables bundled in every platform release archive.
var AllReleaseBinaries = []string{"wefty", "wefty-l1", "wefty-l3", "wefty-agent"}

// RoleBinaries maps Wefty node roles to the exact executables required by each
// role inside a release archive (checked offline without extracting/installing).
var RoleBinaries = map[string][]string{
	"control-plane": {"wefty", "wefty-l1", "wefty-l3", "wefty-agent"},
	"join":          {"wefty", "wefty-agent"},
}

// SupportedPlatforms is the fixed Unix v1 release target matrix. Windows is
// explicitly excluded (not compilable or supported by Wefty's POSIX runtime).
var SupportedPlatforms = []string{
	"darwin/arm64",
	"darwin/amd64",
	"linux/arm64",
	"linux/amd64",
}

var (
	stableTagPattern     = regexp.MustCompile(`^v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$`)
	prereleaseTagPattern = regexp.MustCompile(`^v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)-(alpha|beta|rc)\.(0|[1-9][0-9]*)$`)
	// testTagPattern allows synthetic validation tags (e.g. v0.0.0-test.1 or
	// v0.0.0-test.abcdef1) ONLY when AllowTestOnly is enabled in isolated tests.
	testTagPattern = regexp.MustCompile(`^v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)-test\.[0-9a-z]+$`)
	hex40Pattern   = regexp.MustCompile(`^[0-9a-f]{40}$`)
	hex64Pattern   = regexp.MustCompile(`^[0-9a-f]{64}$`)
)

// FileDigest records the expected SHA-256 hex digest and byte length of a file.
type FileDigest struct {
	SHA256 string `json:"sha256"`
	Size   int64  `json:"size"`
}

// TargetAsset describes one platform release tarball and its inner binaries.
type TargetAsset struct {
	Archive        string                `json:"archive"`
	URL            string                `json:"url"`
	SHA256         string                `json:"sha256"`
	Size           int64                 `json:"size"`
	AppleNotarized bool                  `json:"apple_notarized"`
	AppleTeamID    string                `json:"apple_team_id,omitempty"`
	Binaries       map[string]FileDigest `json:"binaries"`
}

// Manifest is the canonical signed Wefty release manifest (schema_version 1).
type Manifest struct {
	SchemaVersion int                    `json:"schema_version"`
	Repo          string                 `json:"repo"`
	Tag           string                 `json:"tag"`
	Version       string                 `json:"version"`
	Commit        string                 `json:"commit"`
	Channel       string                 `json:"channel"`
	PublishedAt   string                 `json:"published_at"`
	GoVersion     string                 `json:"go_version"`
	KeyID         string                 `json:"key_id"`
	TestOnly      bool                   `json:"test_only"`
	Skills        map[string]FileDigest  `json:"skills"`
	Targets       map[string]TargetAsset `json:"targets"`
}

// SemVer represents a parsed Wefty release tag version.
type SemVer struct {
	Major      int
	Minor      int
	Patch      int
	Prerelease string // "", "alpha", "beta", "rc", or "test"
	PreNum     int
	PreRaw     string
}

// ParseReleaseTag parses a production release tag (stable or prerelease).
func ParseReleaseTag(tag string) (SemVer, string, error) {
	return parseReleaseTag(tag, false)
}

func parseReleaseTag(tag string, allowTestTag bool) (SemVer, string, error) {
	if m := stableTagPattern.FindStringSubmatch(tag); m != nil {
		major, err := parseSemVerComponent(m[1])
		if err != nil {
			return SemVer{}, "", err
		}
		minor, err := parseSemVerComponent(m[2])
		if err != nil {
			return SemVer{}, "", err
		}
		patch, err := parseSemVerComponent(m[3])
		if err != nil {
			return SemVer{}, "", err
		}
		return SemVer{
			Major: major,
			Minor: minor,
			Patch: patch,
		}, "stable", nil
	}
	if m := prereleaseTagPattern.FindStringSubmatch(tag); m != nil {
		major, err := parseSemVerComponent(m[1])
		if err != nil {
			return SemVer{}, "", err
		}
		minor, err := parseSemVerComponent(m[2])
		if err != nil {
			return SemVer{}, "", err
		}
		patch, err := parseSemVerComponent(m[3])
		if err != nil {
			return SemVer{}, "", err
		}
		preNum, err := parseSemVerComponent(m[5])
		if err != nil {
			return SemVer{}, "", err
		}
		return SemVer{
			Major:      major,
			Minor:      minor,
			Patch:      patch,
			Prerelease: m[4],
			PreNum:     preNum,
			PreRaw:     m[4] + "." + m[5],
		}, "prerelease", nil
	}
	if allowTestTag {
		if m := testTagPattern.FindStringSubmatch(tag); m != nil {
			major, err := parseSemVerComponent(m[1])
			if err != nil {
				return SemVer{}, "", err
			}
			minor, err := parseSemVerComponent(m[2])
			if err != nil {
				return SemVer{}, "", err
			}
			patch, err := parseSemVerComponent(m[3])
			if err != nil {
				return SemVer{}, "", err
			}
			suffix := strings.TrimPrefix(tag[strings.Index(tag, "-test.")+1:], "test.")
			preNum := -1
			if isAllDigits(suffix) {
				num, err := parseSemVerComponent(suffix)
				if err != nil {
					return SemVer{}, "", err
				}
				preNum = num
			}
			return SemVer{
				Major:      major,
				Minor:      minor,
				Patch:      patch,
				Prerelease: "test",
				PreNum:     preNum,
				PreRaw:     "test." + suffix,
			}, "prerelease", nil
		}
	}
	return SemVer{}, "", fmt.Errorf("%w: invalid release tag %q (expected vX.Y.Z or vX.Y.Z-(alpha|beta|rc).N)", ErrManifestInvalid, tag)
}

func parseSemVerComponent(s string) (int, error) {
	v, err := strconv.ParseInt(s, 10, 32)
	if err != nil || v < 0 || v > MaxSemVerComponent {
		return 0, fmt.Errorf("%w: %w: component %q exceeds maximum %d", ErrManifestInvalid, ErrVersionOutOfRange, s, MaxSemVerComponent)
	}
	return int(v), nil
}

func isAllDigits(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

// CompareSemVer compares two valid SemVer values per SemVer 2.0.0 precedence.
// Returns -1 if a < b, 0 if a == b, +1 if a > b.
func CompareSemVer(a, b SemVer) int {
	if a.Major != b.Major {
		return cmpInt(a.Major, b.Major)
	}
	if a.Minor != b.Minor {
		return cmpInt(a.Minor, b.Minor)
	}
	if a.Patch != b.Patch {
		return cmpInt(a.Patch, b.Patch)
	}
	if a.Prerelease == "" && b.Prerelease == "" {
		return 0
	}
	if a.Prerelease == "" {
		return 1 // stable > prerelease
	}
	if b.Prerelease == "" {
		return -1
	}
	if a.Prerelease != b.Prerelease {
		return cmpInt(prereleaseRank(a.Prerelease), prereleaseRank(b.Prerelease))
	}
	if a.PreNum >= 0 && b.PreNum >= 0 {
		if a.PreNum != b.PreNum {
			return cmpInt(a.PreNum, b.PreNum)
		}
		return strings.Compare(a.PreRaw, b.PreRaw)
	}
	if a.PreNum >= 0 && b.PreNum < 0 {
		return -1 // SemVer 2.0.0: numeric identifiers have lower precedence than non-numeric
	}
	if a.PreNum < 0 && b.PreNum >= 0 {
		return 1
	}
	return strings.Compare(a.PreRaw, b.PreRaw)
}

func prereleaseRank(kind string) int {
	switch kind {
	case "test":
		return 0
	case "alpha":
		return 1
	case "beta":
		return 2
	case "rc":
		return 3
	default:
		return -1
	}
}

func cmpInt(a, b int) int {
	if a < b {
		return -1
	}
	if a > b {
		return 1
	}
	return 0
}

// CompareReleaseTags compares two release tag strings.
func CompareReleaseTags(a, b string, allowTestTag bool) (int, error) {
	va, _, err := parseReleaseTag(a, allowTestTag)
	if err != nil {
		return 0, err
	}
	vb, _, err := parseReleaseTag(b, allowTestTag)
	if err != nil {
		return 0, err
	}
	return CompareSemVer(va, vb), nil
}

// IsSupportedPlatform reports whether goos/goarch is in the supported Unix matrix.
func IsSupportedPlatform(goos, goarch string) bool {
	target := goos + "/" + goarch
	for _, p := range SupportedPlatforms {
		if p == target {
			return true
		}
	}
	return false
}

// ArchiveName returns the canonical release archive filename for a tag and platform.
func ArchiveName(tag, goos, goarch string) string {
	return fmt.Sprintf("wefty_%s_%s_%s.tar.gz", tag, goos, goarch)
}

// FixedTagAssetURL builds the fixed-version download URL for a release asset.
func FixedTagAssetURL(downloadBaseURL, tag, asset string) string {
	base := strings.TrimRight(downloadBaseURL, "/")
	if base == "" {
		base = DefaultDownloadBaseURL
	}
	return base + "/" + tag + "/" + asset
}

// ParseManifestStrictly decodes raw JSON bytes into Manifest with strict unknown-field
// rejection and rejects trailing data.
func ParseManifestStrictly(raw []byte) (Manifest, error) {
	var m Manifest
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&m); err != nil {
		return Manifest{}, fmt.Errorf("%w: decode release manifest: %v", ErrManifestInvalid, err)
	}
	var trailing any
	if err := dec.Decode(&trailing); !errors.Is(err, io.EOF) {
		return Manifest{}, fmt.Errorf("%w: release manifest contains trailing data", ErrManifestInvalid)
	}
	return m, nil
}

// ManifestValidationOptions controls strict semantic validation of a verified manifest.
type ManifestValidationOptions struct {
	ExpectedRepo    string
	ExpectedTag     string
	DownloadBaseURL string
	RequireStable   bool
	AllowTestOnly   bool
	// CurrentVersion and AntiDowngradeFloor, when valid release tags, enforce
	// SemVer anti-rollback unless AllowDowngrade is explicitly true.
	CurrentVersion     string
	AntiDowngradeFloor string
	AllowDowngrade     bool
	GOOS               string
	GOARCH             string
}

// ValidateManifestMetadata validates all manifest-level schema, identity,
// test_only, skill, and target-key invariants independently of selecting a
// specific platform target. It rejects empty target sets and any unsupported
// platform entries.
func ValidateManifestMetadata(m Manifest, opts ManifestValidationOptions) error {
	if m.SchemaVersion != ManifestSchemaVersion {
		return fmt.Errorf("%w: unsupported release manifest schema_version %d (want %d)", ErrManifestInvalid, m.SchemaVersion, ManifestSchemaVersion)
	}
	if m.TestOnly && !opts.AllowTestOnly {
		return fmt.Errorf("%w: refusing test_only release manifest in production mode", ErrManifestInvalid)
	}
	expectedRepo := opts.ExpectedRepo
	if expectedRepo == "" {
		expectedRepo = DefaultRepo
	}
	if m.Repo != expectedRepo {
		return fmt.Errorf("%w: release manifest repo %q does not match %q", ErrManifestInvalid, m.Repo, expectedRepo)
	}
	if opts.ExpectedTag == "" {
		return fmt.Errorf("%w: expected release tag must not be empty", ErrManifestInvalid)
	}
	if m.Tag != opts.ExpectedTag || m.Version != opts.ExpectedTag {
		return fmt.Errorf("%w: release manifest tag/version (%q/%q) does not match requested tag %q", ErrManifestInvalid, m.Tag, m.Version, opts.ExpectedTag)
	}
	parsedVer, expectedChannel, err := parseReleaseTag(m.Tag, opts.AllowTestOnly)
	if err != nil {
		return err
	}
	if m.Channel != expectedChannel {
		return fmt.Errorf("%w: release manifest channel %q disagrees with tag %q (want %q)", ErrManifestInvalid, m.Channel, m.Tag, expectedChannel)
	}
	if opts.RequireStable && m.Channel != "stable" {
		return fmt.Errorf("%w: refusing non-stable release %q (channel %q) when stable channel is required", ErrManifestInvalid, m.Tag, m.Channel)
	}
	if !hex40Pattern.MatchString(m.Commit) {
		return fmt.Errorf("%w: release manifest commit %q is not a valid 40-char lowercase hex SHA", ErrManifestInvalid, m.Commit)
	}
	if !IsValidKeyID(m.KeyID) {
		return fmt.Errorf("%w: release manifest key_id %q is invalid", ErrManifestInvalid, m.KeyID)
	}
	if !opts.AllowDowngrade {
		if opts.CurrentVersion != "" {
			curVer, _, err := parseReleaseTag(opts.CurrentVersion, opts.AllowTestOnly)
			if err != nil {
				if errors.Is(err, ErrVersionOutOfRange) {
					return fmt.Errorf("installed version %q: %w", opts.CurrentVersion, err)
				}
			} else if CompareSemVer(parsedVer, curVer) < 0 {
				return fmt.Errorf("%w: installed version %s is newer than %s", ErrDowngradeRefused, opts.CurrentVersion, m.Version)
			}
		}
		if opts.AntiDowngradeFloor != "" {
			floorVer, _, err := parseReleaseTag(opts.AntiDowngradeFloor, opts.AllowTestOnly)
			if err != nil {
				return fmt.Errorf("%w: invalid anti-downgrade floor %q: %v", ErrManifestInvalid, opts.AntiDowngradeFloor, err)
			}
			if CompareSemVer(parsedVer, floorVer) < 0 {
				return fmt.Errorf("%w: anti-downgrade floor %s is newer than %s", ErrDowngradeRefused, opts.AntiDowngradeFloor, m.Version)
			}
		}
	}
	if len(m.Skills) != 1 {
		return fmt.Errorf("%w: release manifest must contain only skill entry %q (got %d)", ErrManifestInvalid, SkillArchivePath, len(m.Skills))
	}
	skillDigest, ok := m.Skills[SkillArchivePath]
	if !ok {
		return fmt.Errorf("%w: release manifest missing required skill entry %q", ErrManifestInvalid, SkillArchivePath)
	}
	if err := validateFileDigest(SkillArchivePath, skillDigest); err != nil {
		return err
	}
	if len(m.Targets) == 0 {
		return fmt.Errorf("%w: release manifest must contain at least one target", ErrManifestInvalid)
	}
	platforms := make([]string, 0, len(m.Targets))
	for platform := range m.Targets {
		platforms = append(platforms, platform)
	}
	sort.Strings(platforms)
	for _, platform := range platforms {
		if strings.HasPrefix(platform, "windows/") {
			return fmt.Errorf("%w: release manifest contains unsupported Windows target %q", ErrUnsupportedPlatform, platform)
		}
		goos, goarch, ok := strings.Cut(platform, "/")
		if !ok || !IsSupportedPlatform(goos, goarch) {
			return fmt.Errorf("%w: release manifest contains unsupported target %q (supported: %s)", ErrUnsupportedPlatform, platform, strings.Join(SupportedPlatforms, ", "))
		}
	}
	return nil
}

// ValidateAllManifestTargets validates manifest metadata (independently of target
// selection, rejecting empty target sets) and validates every target asset in the
// manifest in deterministic sorted order.
func ValidateAllManifestTargets(m Manifest, opts ManifestValidationOptions) error {
	if err := ValidateManifestMetadata(m, opts); err != nil {
		return err
	}
	platforms := make([]string, 0, len(m.Targets))
	for platform := range m.Targets {
		platforms = append(platforms, platform)
	}
	sort.Strings(platforms)
	for _, platform := range platforms {
		goos, goarch, _ := strings.Cut(platform, "/")
		if err := validateTargetAsset(m, goos, goarch, m.Targets[platform], opts.DownloadBaseURL); err != nil {
			return fmt.Errorf("target %s: %w", platform, err)
		}
	}
	return nil
}

// ValidateManifest checks all semantic invariants on the entire manifest
// (metadata plus every target asset, matching offline verification) before
// selecting and returning the validated target asset for opts.GOOS/opts.GOARCH.
func ValidateManifest(m Manifest, opts ManifestValidationOptions) (TargetAsset, error) {
	if err := ValidateAllManifestTargets(m, opts); err != nil {
		return TargetAsset{}, err
	}
	if !IsSupportedPlatform(opts.GOOS, opts.GOARCH) {
		return TargetAsset{}, fmt.Errorf("%w: unsupported platform %s/%s (supported: %s)", ErrUnsupportedPlatform, opts.GOOS, opts.GOARCH, strings.Join(SupportedPlatforms, ", "))
	}
	targetKey := opts.GOOS + "/" + opts.GOARCH
	target, ok := m.Targets[targetKey]
	if !ok {
		return TargetAsset{}, fmt.Errorf("%w: release manifest does not contain target %q", ErrManifestInvalid, targetKey)
	}
	return target, nil
}

func validateTargetAsset(m Manifest, goos, goarch string, target TargetAsset, downloadBaseURL string) error {
	targetKey := goos + "/" + goarch
	expectedArchive := ArchiveName(m.Tag, goos, goarch)
	if target.Archive != expectedArchive {
		return fmt.Errorf("%w: release manifest archive %q for %s does not match expected %q", ErrManifestInvalid, target.Archive, targetKey, expectedArchive)
	}
	downloadBase := downloadBaseURL
	if downloadBase == "" {
		downloadBase = DefaultDownloadBaseURL
	}
	expectedURL := FixedTagAssetURL(downloadBase, m.Tag, target.Archive)
	if target.URL != expectedURL {
		return fmt.Errorf("%w: release manifest target URL %q does not match expected fixed-tag URL %q", ErrManifestInvalid, target.URL, expectedURL)
	}
	if err := validateFileDigest(target.Archive, FileDigest{SHA256: target.SHA256, Size: target.Size}); err != nil {
		return err
	}
	if target.Size > MaxCompressedArchiveBytes {
		return fmt.Errorf("%w: release manifest archive %s size %d exceeds maximum allowed %d bytes", ErrCompressedLimitExceeded, target.Archive, target.Size, MaxCompressedArchiveBytes)
	}
	if target.AppleNotarized && goos != "darwin" {
		return fmt.Errorf("%w: apple_notarized is only valid for darwin targets, not %s", ErrManifestInvalid, targetKey)
	}
	if target.AppleNotarized && goos == "darwin" && strings.TrimSpace(target.AppleTeamID) == "" {
		return fmt.Errorf("%w: apple_notarized darwin target must specify apple_team_id", ErrManifestInvalid)
	}
	if len(target.Binaries) != len(AllReleaseBinaries) {
		return fmt.Errorf("%w: release manifest target %s must declare exactly %d binaries (got %d)", ErrManifestInvalid, targetKey, len(AllReleaseBinaries), len(target.Binaries))
	}
	for _, bin := range AllReleaseBinaries {
		d, exists := target.Binaries[bin]
		if !exists {
			return fmt.Errorf("%w: release manifest target %s missing binary digest for %q", ErrManifestInvalid, targetKey, bin)
		}
		if err := validateFileDigest("bin/"+bin, d); err != nil {
			return err
		}
	}
	return nil
}

func validateFileDigest(name string, d FileDigest) error {
	if !hex64Pattern.MatchString(d.SHA256) {
		return fmt.Errorf("%w: invalid sha256 digest for %s: %q", ErrManifestInvalid, name, d.SHA256)
	}
	if d.Size <= 0 {
		return fmt.Errorf("%w: invalid size for %s: %d", ErrManifestInvalid, name, d.Size)
	}
	return nil
}
