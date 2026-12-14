package releasepkg

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/Derek-X-Wang/wefty/internal/releaseverify"
	"golang.org/x/crypto/ssh"
)

// TargetBuildOptions configures building and archiving one Unix platform target.
type TargetBuildOptions struct {
	RepoRoot       string
	Tag            string
	Commit         string
	GOOS           string
	GOARCH         string
	OutputDir      string
	AppleNotarized bool
	AppleTeamID    string
	AllowTestTag   bool
	// PrebuiltBinariesDir, when non-empty, packages already-built (e.g. Apple-signed)
	// binaries from this directory instead of invoking `go build`.
	PrebuiltBinariesDir string
	// SkipExecHeaderCheck is test-only for synthetic non-ELF/Mach-O stand-ins.
	SkipExecHeaderCheck bool
}

// TargetMetadata records the packaged archive and inner file digests for one target.
type TargetMetadata struct {
	Platform       string                              `json:"platform"`
	GOOS           string                              `json:"goos"`
	GOARCH         string                              `json:"goarch"`
	Archive        string                              `json:"archive"`
	ArchivePath    string                              `json:"-"`
	SHA256         string                              `json:"sha256"`
	Size           int64                               `json:"size"`
	AppleNotarized bool                                `json:"apple_notarized"`
	AppleTeamID    string                              `json:"apple_team_id,omitempty"`
	Binaries       map[string]releaseverify.FileDigest `json:"binaries"`
	Skill          releaseverify.FileDigest            `json:"skill"`
}

// BuildAndPackageTarget builds (or takes prebuilt) binaries for one supported
// platform and writes a deterministic release .tar.gz into OutputDir.
func BuildAndPackageTarget(ctx context.Context, opts TargetBuildOptions) (TargetMetadata, error) {
	if !releaseverify.IsSupportedPlatform(opts.GOOS, opts.GOARCH) {
		return TargetMetadata{}, fmt.Errorf("unsupported release target %s/%s (supported: %s)", opts.GOOS, opts.GOARCH, strings.Join(releaseverify.SupportedPlatforms, ", "))
	}
	if err := validateTag(opts.Tag, opts.AllowTestTag); err != nil {
		return TargetMetadata{}, err
	}
	if !isHex40(opts.Commit) {
		return TargetMetadata{}, fmt.Errorf("commit %q must be a 40-char lowercase hex SHA", opts.Commit)
	}
	if opts.RepoRoot == "" || opts.OutputDir == "" {
		return TargetMetadata{}, errors.New("repo root and output directory are required")
	}
	if err := os.MkdirAll(opts.OutputDir, 0o755); err != nil {
		return TargetMetadata{}, err
	}

	binDir := opts.PrebuiltBinariesDir
	if binDir == "" {
		tmp, err := os.MkdirTemp("", "wefty-release-build-*")
		if err != nil {
			return TargetMetadata{}, err
		}
		defer os.RemoveAll(tmp)
		binDir = tmp
		if err := buildBinaries(ctx, opts.RepoRoot, binDir, opts.Tag, opts.Commit, opts.GOOS, opts.GOARCH); err != nil {
			return TargetMetadata{}, err
		}
	}

	return PackageTargetArchive(opts, binDir)
}

func buildBinaries(ctx context.Context, repoRoot, outDir, tag, commit, goos, goarch string) error {
	ldflags := fmt.Sprintf("-s -w -buildid= -X main.version=%s -X main.commit=%s", tag, commit)
	args := []string{
		"build",
		"-trimpath",
		"-buildvcs=false",
		"-ldflags=" + ldflags,
		"-o", outDir + string(filepath.Separator),
	}
	for _, bin := range releaseverify.AllReleaseBinaries {
		args = append(args, "./cmd/"+bin)
	}
	cmd := exec.CommandContext(ctx, "go", args...)
	cmd.Dir = repoRoot
	env := slices.DeleteFunc(slices.Clone(os.Environ()), func(v string) bool {
		key, _, _ := strings.Cut(v, "=")
		return slices.Contains([]string{"GOOS", "GOARCH", "GOFLAGS", "CGO_ENABLED"}, key)
	})
	env = append(env, "CGO_ENABLED=0", "GOOS="+goos, "GOARCH="+goarch, "GOFLAGS=")
	cmd.Env = env
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("go build %s/%s failed: %w: %s", goos, goarch, err, strings.TrimSpace(string(out)))
	}
	return nil
}

// PackageTargetArchive creates a byte-deterministic .tar.gz for one target from
// binaries in binDir plus repoRoot's skills/wefty/SKILL.md, LICENSE, and README.md.
func PackageTargetArchive(opts TargetBuildOptions, binDir string) (TargetMetadata, error) {
	type entry struct {
		name string
		data []byte
		mode int64
	}
	var entries []entry
	binDigests := map[string]releaseverify.FileDigest{}

	for _, name := range releaseverify.AllReleaseBinaries {
		p := filepath.Join(binDir, name)
		if !opts.SkipExecHeaderCheck {
			if err := releaseverify.VerifyExecutablePlatform(p, opts.GOOS, opts.GOARCH); err != nil {
				return TargetMetadata{}, fmt.Errorf("built binary %s failed platform header check: %w", name, err)
			}
		}
		data, err := os.ReadFile(p)
		if err != nil {
			return TargetMetadata{}, fmt.Errorf("read binary %s: %w", name, err)
		}
		if len(data) == 0 {
			return TargetMetadata{}, fmt.Errorf("binary %s is empty", name)
		}
		binDigests[name] = digestOf(data)
		entries = append(entries, entry{name: "bin/" + name, data: data, mode: 0o755})
	}

	skillBytes, err := os.ReadFile(filepath.Join(opts.RepoRoot, filepath.FromSlash(releaseverify.SkillArchivePath)))
	if err != nil {
		return TargetMetadata{}, fmt.Errorf("read %s: %w", releaseverify.SkillArchivePath, err)
	}
	licenseBytes, err := os.ReadFile(filepath.Join(opts.RepoRoot, "LICENSE"))
	if err != nil {
		return TargetMetadata{}, fmt.Errorf("read LICENSE: %w", err)
	}
	readmeBytes, err := os.ReadFile(filepath.Join(opts.RepoRoot, "README.md"))
	if err != nil {
		return TargetMetadata{}, fmt.Errorf("read README.md: %w", err)
	}

	entries = append(entries,
		entry{name: releaseverify.SkillArchivePath, data: skillBytes, mode: 0o644},
		entry{name: "LICENSE", data: licenseBytes, mode: 0o644},
		entry{name: "README.md", data: readmeBytes, mode: 0o644},
	)
	sort.Slice(entries, func(i, j int) bool { return entries[i].name < entries[j].name })

	var buf bytes.Buffer
	gz, err := gzip.NewWriterLevel(&buf, gzip.BestCompression)
	if err != nil {
		return TargetMetadata{}, err
	}
	gz.Header.ModTime = time.Time{}
	gz.Header.OS = 255 // unknown/platform-independent for deterministic output
	tw := tar.NewWriter(gz)
	for _, e := range entries {
		hdr := &tar.Header{
			Name:     e.name,
			Typeflag: tar.TypeReg,
			Mode:     e.mode,
			Size:     int64(len(e.data)),
			ModTime:  time.Unix(0, 0).UTC(),
			Format:   tar.FormatPAX,
		}
		if err := tw.WriteHeader(hdr); err != nil {
			return TargetMetadata{}, err
		}
		if _, err := tw.Write(e.data); err != nil {
			return TargetMetadata{}, err
		}
	}
	if err := tw.Close(); err != nil {
		return TargetMetadata{}, err
	}
	if err := gz.Close(); err != nil {
		return TargetMetadata{}, err
	}

	archiveName := releaseverify.ArchiveName(opts.Tag, opts.GOOS, opts.GOARCH)
	archivePath := filepath.Join(opts.OutputDir, archiveName)
	archiveBytes := buf.Bytes()
	if err := os.WriteFile(archivePath, archiveBytes, 0o644); err != nil {
		return TargetMetadata{}, err
	}
	archiveDigest := digestOf(archiveBytes)

	return TargetMetadata{
		Platform:       opts.GOOS + "/" + opts.GOARCH,
		GOOS:           opts.GOOS,
		GOARCH:         opts.GOARCH,
		Archive:        archiveName,
		ArchivePath:    archivePath,
		SHA256:         archiveDigest.SHA256,
		Size:           archiveDigest.Size,
		AppleNotarized: opts.AppleNotarized,
		AppleTeamID:    opts.AppleTeamID,
		Binaries:       binDigests,
		Skill:          digestOf(skillBytes),
	}, nil
}

// AssembleOptions configures generating the canonical signed release manifest,
// detached signature, and SHA256SUMS from packaged tarballs.
type AssembleOptions struct {
	Repo              string
	Tag               string
	Commit            string
	GoVersion         string
	PublishedAt       time.Time
	DownloadBaseURL   string
	KeyID             string
	PrivateKey        ed25519.PrivateKey
	TrustedKeys       []releaseverify.TrustedKey
	TestOnly          bool
	RequireFullMatrix bool
	ArchivesDir       string
	OutputDir         string
	AppleNotarized    map[string]bool
	AppleTeamID       string
	// ArchiveLimits overrides default compressed/decompressed archive caps (zero uses production defaults).
	ArchiveLimits releaseverify.ArchiveLimits
}

// AssembleResult reports the paths and manifest produced by AssembleRelease.
type AssembleResult struct {
	Manifest       releaseverify.Manifest
	ManifestPath   string
	SignaturePath  string
	SHA256SumsPath string
}

// AssembleRelease re-hashes all packaged platform archives and inner files directly
// from disk, constructs the canonical manifest, signs it with OpenSSH SSHSIG,
// verifies the signature back against TrustedKeys, and writes SHA256SUMS.
func AssembleRelease(opts AssembleOptions) (AssembleResult, error) {
	if opts.Repo == "" {
		opts.Repo = releaseverify.DefaultRepo
	}
	if opts.DownloadBaseURL == "" {
		opts.DownloadBaseURL = releaseverify.DefaultDownloadBaseURL
	}
	if err := validateTag(opts.Tag, opts.TestOnly); err != nil {
		return AssembleResult{}, err
	}
	if !isHex40(opts.Commit) {
		return AssembleResult{}, fmt.Errorf("commit %q must be a 40-char lowercase hex SHA", opts.Commit)
	}
	if opts.KeyID == "" {
		return AssembleResult{}, errors.New("key_id must not be empty")
	}
	if len(opts.PrivateKey) != ed25519.PrivateKeySize {
		return AssembleResult{}, errors.New("ed25519 private key is required")
	}
	if len(opts.TrustedKeys) == 0 {
		return AssembleResult{}, errors.New("trusted keys must include the signing public key for self-verification")
	}
	if opts.OutputDir == "" {
		return AssembleResult{}, errors.New("output directory is required")
	}
	if err := os.MkdirAll(opts.OutputDir, 0o755); err != nil {
		return AssembleResult{}, err
	}

	channel := "stable"
	if strings.Contains(opts.Tag, "-") {
		channel = "prerelease"
	}
	publishedAt := opts.PublishedAt.UTC()
	if publishedAt.IsZero() {
		publishedAt = time.Now().UTC()
	}

	targets := map[string]releaseverify.TargetAsset{}
	var skillDigest *releaseverify.FileDigest
	sumEntries := map[string]string{}

	expectedArchives := map[string]bool{}
	for _, platform := range releaseverify.SupportedPlatforms {
		goos, goarch, _ := strings.Cut(platform, "/")
		expectedArchives[releaseverify.ArchiveName(opts.Tag, goos, goarch)] = true
	}
	dirEntries, err := os.ReadDir(opts.ArchivesDir)
	if err != nil {
		return AssembleResult{}, fmt.Errorf("read archives directory: %w", err)
	}
	for _, entry := range dirEntries {
		name := entry.Name()
		if !strings.HasSuffix(name, ".tar.gz") {
			continue
		}
		if !expectedArchives[name] {
			return AssembleResult{}, fmt.Errorf("unexpected or mislabeled archive %q in archives directory for tag %s", name, opts.Tag)
		}
	}

	for _, platform := range releaseverify.SupportedPlatforms {
		goos, goarch, _ := strings.Cut(platform, "/")
		archiveName := releaseverify.ArchiveName(opts.Tag, goos, goarch)
		archivePath := filepath.Join(opts.ArchivesDir, archiveName)
		outArchivePath := ""
		if filepath.Clean(opts.ArchivesDir) != filepath.Clean(opts.OutputDir) {
			outArchivePath = filepath.Join(opts.OutputDir, archiveName)
		}
		ad, inspectedBins, inspectedSkill, err := inspectAndCopyArchive(archivePath, outArchivePath, goos, goarch, opts.ArchiveLimits)
		if errors.Is(err, os.ErrNotExist) {
			if opts.RequireFullMatrix {
				return AssembleResult{}, fmt.Errorf("missing required platform archive %s", archiveName)
			}
			continue
		}
		if err != nil {
			return AssembleResult{}, fmt.Errorf("inspect %s: %w", archiveName, err)
		}
		if skillDigest == nil {
			copySkill := inspectedSkill
			skillDigest = &copySkill
		} else if *skillDigest != inspectedSkill {
			return AssembleResult{}, fmt.Errorf("skill digest in %s differs from other targets", archiveName)
		}

		sumEntries[archiveName] = ad.SHA256

		notarized := opts.AppleNotarized != nil && opts.AppleNotarized[platform]
		teamID := ""
		if notarized {
			if goos != "darwin" {
				return AssembleResult{}, fmt.Errorf("apple_notarized is only valid for darwin targets, not %s", platform)
			}
			if strings.TrimSpace(opts.AppleTeamID) == "" {
				return AssembleResult{}, errors.New("apple_notarized darwin target requires non-empty apple_team_id")
			}
			teamID = opts.AppleTeamID
		}
		targets[platform] = releaseverify.TargetAsset{
			Archive:        archiveName,
			URL:            releaseverify.FixedTagAssetURL(opts.DownloadBaseURL, opts.Tag, archiveName),
			SHA256:         ad.SHA256,
			Size:           ad.Size,
			AppleNotarized: notarized,
			AppleTeamID:    teamID,
			Binaries:       inspectedBins,
		}
	}
	if len(targets) == 0 || skillDigest == nil {
		return AssembleResult{}, errors.New("no release archives found to assemble")
	}

	manifest := releaseverify.Manifest{
		SchemaVersion: releaseverify.ManifestSchemaVersion,
		Repo:          opts.Repo,
		Tag:           opts.Tag,
		Version:       opts.Tag,
		Commit:        opts.Commit,
		Channel:       channel,
		PublishedAt:   publishedAt.Format(time.RFC3339),
		GoVersion:     opts.GoVersion,
		KeyID:         opts.KeyID,
		TestOnly:      opts.TestOnly,
		Skills: map[string]releaseverify.FileDigest{
			releaseverify.SkillArchivePath: *skillDigest,
		},
		Targets: targets,
	}

	rawManifest, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return AssembleResult{}, err
	}
	rawManifest = append(rawManifest, '\n')

	sigBytes, err := releaseverify.SignSSHSig(opts.PrivateKey, rawManifest)
	if err != nil {
		return AssembleResult{}, err
	}
	// Fail-closed self-verification before writing artifacts.
	if _, err := releaseverify.VerifySSHSig(rawManifest, sigBytes, opts.TrustedKeys, opts.KeyID, publishedAt); err != nil {
		return AssembleResult{}, fmt.Errorf("self-verification of signed manifest failed: %w", err)
	}
	if err := releaseverify.ValidateAllManifestTargets(manifest, releaseverify.ManifestValidationOptions{
		ExpectedRepo:    opts.Repo,
		ExpectedTag:     opts.Tag,
		DownloadBaseURL: opts.DownloadBaseURL,
		AllowTestOnly:   opts.TestOnly,
	}); err != nil {
		return AssembleResult{}, fmt.Errorf("manifest self-validation failed: %w", err)
	}

	manifestPath := filepath.Join(opts.OutputDir, releaseverify.ManifestFilename)
	if err := os.WriteFile(manifestPath, rawManifest, 0o644); err != nil {
		return AssembleResult{}, err
	}
	sigPath := filepath.Join(opts.OutputDir, releaseverify.ManifestSignatureFilename)
	if err := os.WriteFile(sigPath, sigBytes, 0o644); err != nil {
		return AssembleResult{}, err
	}

	sumEntries[releaseverify.ManifestFilename] = digestOf(rawManifest).SHA256
	var names []string
	for k := range sumEntries {
		names = append(names, k)
	}
	sort.Strings(names)
	var sumBuf bytes.Buffer
	for _, name := range names {
		fmt.Fprintf(&sumBuf, "%s  %s\n", sumEntries[name], name)
	}
	sumsPath := filepath.Join(opts.OutputDir, "SHA256SUMS")
	if err := os.WriteFile(sumsPath, sumBuf.Bytes(), 0o644); err != nil {
		return AssembleResult{}, err
	}

	result := AssembleResult{
		Manifest:       manifest,
		ManifestPath:   manifestPath,
		SignaturePath:  sigPath,
		SHA256SumsPath: sumsPath,
	}
	return result, nil
}

// ParseOpenSSHPrivateKey parses an unencrypted OpenSSH Ed25519 private key file.
func ParseOpenSSHPrivateKey(pemBytes []byte) (ed25519.PrivateKey, string, error) {
	raw, err := ssh.ParseRawPrivateKey(pemBytes)
	if err != nil {
		return nil, "", err
	}
	priv, ok := raw.(*ed25519.PrivateKey)
	if !ok {
		return nil, "", fmt.Errorf("expected Ed25519 private key, got %T", raw)
	}
	pub, err := ssh.NewPublicKey(priv.Public())
	if err != nil {
		return nil, "", err
	}
	return *priv, strings.TrimSpace(string(ssh.MarshalAuthorizedKey(pub))), nil
}

// ReadGoModVersion extracts the `go X.Y.Z` version from go.mod.
func ReadGoModVersion(repoRoot string) (string, error) {
	raw, err := os.ReadFile(filepath.Join(repoRoot, "go.mod"))
	if err != nil {
		return "", err
	}
	for _, line := range strings.Split(string(raw), "\n") {
		fields := strings.Fields(line)
		if len(fields) >= 2 && fields[0] == "go" {
			return fields[1], nil
		}
	}
	return "", errors.New("go.mod does not declare a go version")
}

func inspectAndCopyArchive(archivePath, outArchivePath, goos, goarch string, limits releaseverify.ArchiveLimits) (releaseverify.FileDigest, map[string]releaseverify.FileDigest, releaseverify.FileDigest, error) {
	if limits.MaxCompressedBytes <= 0 {
		limits.MaxCompressedBytes = releaseverify.MaxCompressedArchiveBytes
	}
	if limits.MaxDecompressedBytes <= 0 {
		limits.MaxDecompressedBytes = releaseverify.MaxTotalDecompressedBytes
	}
	if limits.MaxEntryBytes <= 0 {
		limits.MaxEntryBytes = releaseverify.MaxExtractedFileBytes
	}

	f, err := os.Open(archivePath)
	if err != nil {
		return releaseverify.FileDigest{}, nil, releaseverify.FileDigest{}, err
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil {
		return releaseverify.FileDigest{}, nil, releaseverify.FileDigest{}, err
	}
	if !fi.Mode().IsRegular() {
		return releaseverify.FileDigest{}, nil, releaseverify.FileDigest{}, fmt.Errorf("archive %s is not a regular file", archivePath)
	}
	if fi.Size() > limits.MaxCompressedBytes {
		return releaseverify.FileDigest{}, nil, releaseverify.FileDigest{}, fmt.Errorf("compressed archive size %d exceeds limit (%d bytes)", fi.Size(), limits.MaxCompressedBytes)
	}

	hasher := sha256.New()
	var dstWriter io.Writer = hasher
	var tmpCopy *os.File
	tmpCopyPath := ""
	if outArchivePath != "" {
		tmpCopy, err = os.CreateTemp(filepath.Dir(outArchivePath), ".assemble-*.tar.gz")
		if err != nil {
			return releaseverify.FileDigest{}, nil, releaseverify.FileDigest{}, err
		}
		tmpCopyPath = tmpCopy.Name()
		defer func() {
			if tmpCopy != nil {
				_ = tmpCopy.Close()
			}
			if tmpCopyPath != "" {
				_ = os.Remove(tmpCopyPath)
			}
		}()
		dstWriter = io.MultiWriter(hasher, tmpCopy)
	}

	stream := io.TeeReader(f, dstWriter)
	btg, err := releaseverify.OpenBoundedTarGz(stream, limits)
	if err != nil {
		return releaseverify.FileDigest{}, nil, releaseverify.FileDigest{}, err
	}
	defer btg.Close()

	bins, skill, err := inspectArchiveTar(btg, goos, goarch)
	if err != nil {
		return releaseverify.FileDigest{}, nil, releaseverify.FileDigest{}, err
	}

	if tmpCopy != nil {
		if err := tmpCopy.Chmod(0o644); err != nil {
			return releaseverify.FileDigest{}, nil, releaseverify.FileDigest{}, err
		}
		if err := tmpCopy.Close(); err != nil {
			return releaseverify.FileDigest{}, nil, releaseverify.FileDigest{}, err
		}
		tmpCopy = nil
		if err := os.Rename(tmpCopyPath, outArchivePath); err != nil {
			return releaseverify.FileDigest{}, nil, releaseverify.FileDigest{}, err
		}
		tmpCopyPath = ""
	}

	archiveDigest := releaseverify.FileDigest{
		SHA256: hex.EncodeToString(hasher.Sum(nil)),
		Size:   btg.CompressedBytesRead(),
	}
	return archiveDigest, bins, skill, nil
}

func inspectArchiveTar(btg *releaseverify.BoundedTarGz, goos, goarch string) (map[string]releaseverify.FileDigest, releaseverify.FileDigest, error) {
	tr := btg.Tar
	limits := btg.Limits
	bins := map[string]releaseverify.FileDigest{}
	seen := map[string]bool{}
	var skill releaseverify.FileDigest
	hasSkill := false
	var totalBytes int64
	entryCount := 0

	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, releaseverify.FileDigest{}, err
		}
		entryCount++
		if entryCount > 64 {
			return nil, releaseverify.FileDigest{}, errors.New("unsafe archive exceeds maximum entry count")
		}
		if hdr.Typeflag == tar.TypeXGlobalHeader || hdr.Typeflag == tar.TypeXHeader {
			continue
		}
		cleanName, err := releaseverify.ValidateArchiveEntryPath(hdr.Name, hdr.Typeflag == tar.TypeDir)
		if err != nil {
			return nil, releaseverify.FileDigest{}, err
		}
		if seen[cleanName] {
			return nil, releaseverify.FileDigest{}, fmt.Errorf("duplicate tar entry %q", cleanName)
		}
		seen[cleanName] = true

		switch hdr.Typeflag {
		case tar.TypeDir:
			if !releaseverify.AllowedArchiveDir(cleanName) {
				return nil, releaseverify.FileDigest{}, fmt.Errorf("unexpected directory entry %q", cleanName)
			}
			continue
		case tar.TypeReg:
			if !releaseverify.AllowedArchiveFile(cleanName) {
				return nil, releaseverify.FileDigest{}, fmt.Errorf("unexpected tar entry %q", cleanName)
			}
		default:
			return nil, releaseverify.FileDigest{}, fmt.Errorf("unexpected non-regular tar entry %q (type %q)", cleanName, string(hdr.Typeflag))
		}

		if hdr.Size < 0 || hdr.Size > limits.MaxEntryBytes {
			return nil, releaseverify.FileDigest{}, fmt.Errorf("tar entry %q size %d exceeds limit", cleanName, hdr.Size)
		}
		totalBytes += hdr.Size
		if totalBytes > limits.MaxDecompressedBytes {
			return nil, releaseverify.FileDigest{}, fmt.Errorf("archive decompressed size exceeds limit (%d bytes)", limits.MaxDecompressedBytes)
		}

		data, err := io.ReadAll(io.LimitReader(tr, limits.MaxEntryBytes+1))
		if err != nil {
			return nil, releaseverify.FileDigest{}, err
		}
		if int64(len(data)) > limits.MaxEntryBytes {
			return nil, releaseverify.FileDigest{}, fmt.Errorf("tar entry %q exceeded read cap", cleanName)
		}
		switch {
		case strings.HasPrefix(cleanName, "bin/"):
			name := strings.TrimPrefix(cleanName, "bin/")
			if !slices.Contains(releaseverify.AllReleaseBinaries, name) {
				return nil, releaseverify.FileDigest{}, fmt.Errorf("unexpected binary entry %q", cleanName)
			}
			if err := releaseverify.VerifyExecutablePlatformBytes(data, goos, goarch); err != nil {
				return nil, releaseverify.FileDigest{}, fmt.Errorf("mislabeled binary %s for %s/%s: %w", name, goos, goarch, err)
			}
			bins[name] = digestOf(data)
		case cleanName == releaseverify.SkillArchivePath:
			skill = digestOf(data)
			hasSkill = true
		case cleanName == "LICENSE" || cleanName == "README.md":
		default:
			return nil, releaseverify.FileDigest{}, fmt.Errorf("unexpected tar entry %q", cleanName)
		}
	}
	if err := btg.VerifyEndOfStream(); err != nil {
		return nil, releaseverify.FileDigest{}, err
	}
	if !hasSkill {
		return nil, releaseverify.FileDigest{}, fmt.Errorf("archive missing %s", releaseverify.SkillArchivePath)
	}
	for _, bin := range releaseverify.AllReleaseBinaries {
		if _, ok := bins[bin]; !ok {
			return nil, releaseverify.FileDigest{}, fmt.Errorf("archive missing bin/%s", bin)
		}
	}
	return bins, skill, nil
}

func digestOf(b []byte) releaseverify.FileDigest {
	s := sha256.Sum256(b)
	return releaseverify.FileDigest{
		SHA256: hex.EncodeToString(s[:]),
		Size:   int64(len(b)),
	}
}

var hex40Re = regexp.MustCompile(`^[0-9a-f]{40}$`)

func isHex40(s string) bool {
	return hex40Re.MatchString(s)
}

func validateTag(tag string, allowTestTag bool) error {
	if _, err := releaseverify.CompareReleaseTags(tag, tag, allowTestTag); err != nil {
		return err
	}
	return nil
}
