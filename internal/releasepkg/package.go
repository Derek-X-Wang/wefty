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
	"runtime"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/Derek-X-Wang/wefty/internal/releaseverify"
	"golang.org/x/crypto/ssh"
)

// ErrOutputExists is returned when AssembleRelease is asked to publish into an
// already-existing destination directory or path.
var ErrOutputExists = errors.New("release output destination already exists")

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
	// CheckNativeVersion, when true and GOOS/GOARCH match the host runner,
	// executes each freshly built binary with --version and asserts stdout == Tag
	// before archiving. Cross-built targets are reported as cross_built without execution.
	CheckNativeVersion bool
	// PrebuiltBinariesDir, when non-empty, packages already-built (e.g. Apple-signed)
	// binaries from this directory instead of invoking `go build`.
	PrebuiltBinariesDir string
	// SkipExecHeaderCheck is test-only for synthetic non-ELF/Mach-O stand-ins.
	SkipExecHeaderCheck bool
	// ArchiveLimits overrides default member/archive byte caps (zero uses production defaults).
	ArchiveLimits releaseverify.ArchiveLimits
}

// TargetMetadata records the packaged archive and inner file digests for one target.
type TargetMetadata struct {
	Platform             string                              `json:"platform"`
	GOOS                 string                              `json:"goos"`
	GOARCH               string                              `json:"goarch"`
	Archive              string                              `json:"archive"`
	ArchivePath          string                              `json:"-"`
	SHA256               string                              `json:"sha256"`
	Size                 int64                               `json:"size"`
	AppleNotarized       bool                                `json:"apple_notarized"`
	AppleTeamID          string                              `json:"apple_team_id,omitempty"`
	CrossBuilt           bool                                `json:"cross_built"`
	NativeVersionChecked bool                                `json:"native_version_checked"`
	Binaries             map[string]releaseverify.FileDigest `json:"binaries"`
	Skill                releaseverify.FileDigest            `json:"skill"`
}

// BuildAndPackageTarget builds (or takes prebuilt) binaries for one supported
// platform and writes a deterministic release .tar.gz atomically into OutputDir.
func BuildAndPackageTarget(ctx context.Context, opts TargetBuildOptions) (TargetMetadata, error) {
	if !releaseverify.IsSupportedPlatform(opts.GOOS, opts.GOARCH) {
		return TargetMetadata{}, fmt.Errorf("%w: unsupported release target %s/%s (supported: %s)", releaseverify.ErrUnsupportedPlatform, opts.GOOS, opts.GOARCH, strings.Join(releaseverify.SupportedPlatforms, ", "))
	}
	if err := validateTag(opts.Tag, opts.AllowTestTag); err != nil {
		return TargetMetadata{}, err
	}
	if !isHex40(opts.Commit) {
		return TargetMetadata{}, fmt.Errorf("%w: commit %q must be a 40-char lowercase hex SHA", releaseverify.ErrManifestInvalid, opts.Commit)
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

	crossBuilt := opts.GOOS != runtime.GOOS || opts.GOARCH != runtime.GOARCH
	nativeChecked := false
	if opts.CheckNativeVersion && !crossBuilt {
		if err := checkNativeBinaryVersions(ctx, binDir, opts.Tag); err != nil {
			return TargetMetadata{}, err
		}
		nativeChecked = true
	}

	meta, err := PackageTargetArchive(opts, binDir)
	if err != nil {
		return TargetMetadata{}, err
	}
	meta.CrossBuilt = crossBuilt
	meta.NativeVersionChecked = nativeChecked
	return meta, nil
}

func checkNativeBinaryVersions(ctx context.Context, binDir, wantTag string) error {
	isoHome, err := os.MkdirTemp("", "wefty-version-check-*")
	if err != nil {
		return err
	}
	defer os.RemoveAll(isoHome)
	for _, bin := range releaseverify.AllReleaseBinaries {
		cmd := exec.CommandContext(ctx, filepath.Join(binDir, bin), "--version")
		cmd.Env = []string{"HOME=" + isoHome, "PATH=/usr/bin:/bin"}
		out, err := cmd.CombinedOutput()
		if err != nil {
			return fmt.Errorf("native %s --version failed: %w: %s", bin, err, strings.TrimSpace(string(out)))
		}
		if got := strings.TrimSpace(string(out)); got != wantTag {
			return fmt.Errorf("native %s --version = %q, want %q", bin, got, wantTag)
		}
	}
	return nil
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
//
// It streams inputs directly into a temporary archive in OutputDir without
// buffering binaries or the whole archive in memory, enforces compressed and
// decompressed byte caps while writing on both sides of gzip (covering headers,
// payloads, padding, and tar/gzip close trailers), and atomically renames into
// place only on complete success so failure never replaces a previous archive
// or leaves partial output.
func PackageTargetArchive(opts TargetBuildOptions, binDir string) (TargetMetadata, error) {
	if !releaseverify.IsSupportedPlatform(opts.GOOS, opts.GOARCH) {
		return TargetMetadata{}, fmt.Errorf("%w: unsupported release target %s/%s", releaseverify.ErrUnsupportedPlatform, opts.GOOS, opts.GOARCH)
	}
	if err := os.MkdirAll(opts.OutputDir, 0o755); err != nil {
		return TargetMetadata{}, err
	}
	limits := opts.ArchiveLimits.WithDefaults()

	type fileSpec struct {
		tarName string
		srcPath string
		mode    int64
		kind    string
		binName string
	}
	specs := make([]fileSpec, 0, len(releaseverify.AllReleaseBinaries)+3)
	for _, name := range releaseverify.AllReleaseBinaries {
		p := filepath.Join(binDir, name)
		if !opts.SkipExecHeaderCheck {
			if err := releaseverify.VerifyExecutablePlatformFile(p, opts.GOOS, opts.GOARCH); err != nil {
				return TargetMetadata{}, fmt.Errorf("built binary %s failed platform header check: %w", name, err)
			}
		}
		specs = append(specs, fileSpec{
			tarName: "bin/" + name,
			srcPath: p,
			mode:    0o755,
			kind:    "binary " + name,
			binName: name,
		})
	}
	specs = append(specs,
		fileSpec{
			tarName: releaseverify.SkillArchivePath,
			srcPath: filepath.Join(opts.RepoRoot, filepath.FromSlash(releaseverify.SkillArchivePath)),
			mode:    0o644,
			kind:    releaseverify.SkillArchivePath,
		},
		fileSpec{
			tarName: "LICENSE",
			srcPath: filepath.Join(opts.RepoRoot, "LICENSE"),
			mode:    0o644,
			kind:    "LICENSE",
		},
		fileSpec{
			tarName: "README.md",
			srcPath: filepath.Join(opts.RepoRoot, "README.md"),
			mode:    0o644,
			kind:    "README.md",
		},
	)
	sort.Slice(specs, func(i, j int) bool { return specs[i].tarName < specs[j].tarName })

	tmpFile, err := os.CreateTemp(opts.OutputDir, ".wefty-pkg-*.tar.gz")
	if err != nil {
		return TargetMetadata{}, err
	}
	tmpPath := tmpFile.Name()
	defer func() {
		if tmpFile != nil {
			_ = tmpFile.Close()
		}
		if tmpPath != "" {
			_ = os.Remove(tmpPath)
		}
	}()

	archiveHasher := sha256.New()
	compWriter := releaseverify.NewStrictLimitWriter(
		io.MultiWriter(tmpFile, archiveHasher),
		limits.MaxCompressedBytes,
		"compressed archive",
		releaseverify.ErrCompressedLimitExceeded,
	)
	gz, err := gzip.NewWriterLevel(compWriter, gzip.BestCompression)
	if err != nil {
		return TargetMetadata{}, err
	}
	gz.Header.ModTime = time.Time{}
	gz.Header.OS = 255 // unknown/platform-independent for deterministic output
	decompWriter := releaseverify.NewStrictLimitWriter(
		gz,
		limits.MaxDecompressedBytes,
		"decompressed archive",
		releaseverify.ErrDecompressedLimitExceeded,
	)
	tw := tar.NewWriter(decompWriter)

	binDigests := map[string]releaseverify.FileDigest{}
	var skillDigest releaseverify.FileDigest

	for _, sp := range specs {
		f, limited, declaredSize, err := releaseverify.OpenBoundedRegularFile(sp.srcPath, limits.MaxEntryBytes, sp.kind, releaseverify.ErrEntryLimitExceeded)
		if err != nil {
			return TargetMetadata{}, fmt.Errorf("open %s: %w", sp.kind, err)
		}
		if declaredSize == 0 && (sp.binName != "" || sp.tarName == releaseverify.SkillArchivePath) {
			_ = f.Close()
			return TargetMetadata{}, fmt.Errorf("%w: %s is empty", releaseverify.ErrMissingArchiveEntry, sp.kind)
		}
		hdr := &tar.Header{
			Name:     sp.tarName,
			Typeflag: tar.TypeReg,
			Mode:     sp.mode,
			Size:     declaredSize,
			ModTime:  time.Unix(0, 0).UTC(),
			Format:   tar.FormatPAX,
		}
		if err := tw.WriteHeader(hdr); err != nil {
			_ = f.Close()
			return TargetMetadata{}, err
		}
		entryHasher := sha256.New()
		n, copyErr := io.Copy(io.MultiWriter(tw, entryHasher), limited)
		closeErr := f.Close()
		if copyErr != nil {
			return TargetMetadata{}, fmt.Errorf("stream %s: %w", sp.kind, copyErr)
		}
		if closeErr != nil {
			return TargetMetadata{}, closeErr
		}
		if n != declaredSize {
			return TargetMetadata{}, fmt.Errorf("file %s size changed during packaging: read %d, stat %d", sp.kind, n, declaredSize)
		}
		fd := releaseverify.FileDigest{
			SHA256: hex.EncodeToString(entryHasher.Sum(nil)),
			Size:   n,
		}
		if sp.binName != "" {
			binDigests[sp.binName] = fd
		} else if sp.tarName == releaseverify.SkillArchivePath {
			skillDigest = fd
		}
	}

	if err := tw.Close(); err != nil {
		return TargetMetadata{}, err
	}
	if err := gz.Close(); err != nil {
		return TargetMetadata{}, err
	}
	if err := tmpFile.Chmod(0o644); err != nil {
		return TargetMetadata{}, err
	}
	if err := tmpFile.Sync(); err != nil {
		return TargetMetadata{}, err
	}
	if err := tmpFile.Close(); err != nil {
		return TargetMetadata{}, err
	}
	tmpFile = nil

	archiveName := releaseverify.ArchiveName(opts.Tag, opts.GOOS, opts.GOARCH)
	archivePath := filepath.Join(opts.OutputDir, archiveName)
	if err := os.Rename(tmpPath, archivePath); err != nil {
		return TargetMetadata{}, err
	}
	tmpPath = ""

	return TargetMetadata{
		Platform:       opts.GOOS + "/" + opts.GOARCH,
		GOOS:           opts.GOOS,
		GOARCH:         opts.GOARCH,
		Archive:        archiveName,
		ArchivePath:    archivePath,
		SHA256:         hex.EncodeToString(archiveHasher.Sum(nil)),
		Size:           compWriter.BytesWritten(),
		AppleNotarized: opts.AppleNotarized,
		AppleTeamID:    opts.AppleTeamID,
		Binaries:       binDigests,
		Skill:          skillDigest,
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
	// beforeOpenSelected is an internal test-only hook invoked right before
	// opening each selected archive path to deterministically test vanished inputs.
	beforeOpenSelected func(archivePath string)
}

// AssembleResult reports the paths and manifest produced by AssembleRelease.
type AssembleResult struct {
	Manifest       releaseverify.Manifest
	ManifestPath   string
	SignaturePath  string
	SHA256SumsPath string
}

// AssembleRelease opens bounded candidate archives, validates every selected
// target through the shared bounded streaming walker (aborting on any missing
// or vanished selected input), signs the canonical manifest ONLY after all
// inputs validate, verifies exact staged directory and checksum inventory
// offline, and publishes the entire directory into a fresh OutputDir with a
// single same-filesystem os.Rename. The promoted directory contains ONLY the
// archives listed in the verified manifest plus wefty-release-manifest.json,
// wefty-release-manifest.json.sig, and SHA256SUMS.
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
		return AssembleResult{}, fmt.Errorf("%w: commit %q must be a 40-char lowercase hex SHA", releaseverify.ErrManifestInvalid, opts.Commit)
	}
	if !releaseverify.IsValidKeyID(opts.KeyID) {
		return AssembleResult{}, fmt.Errorf("%w: key_id %q is invalid", releaseverify.ErrManifestInvalid, opts.KeyID)
	}
	if len(opts.PrivateKey) != ed25519.PrivateKeySize {
		return AssembleResult{}, fmt.Errorf("%w: ed25519 private key is required", releaseverify.ErrSignatureInvalid)
	}
	if len(opts.TrustedKeys) == 0 {
		return AssembleResult{}, releaseverify.ErrNoTrustedKeys
	}
	if strings.TrimSpace(opts.OutputDir) == "" {
		return AssembleResult{}, errors.New("output directory is required")
	}
	outDir := filepath.Clean(opts.OutputDir)
	if outDir == "." || outDir == string(filepath.Separator) {
		return AssembleResult{}, fmt.Errorf("output directory %q must be a fresh subdirectory path", opts.OutputDir)
	}
	if _, err := os.Lstat(outDir); err == nil {
		return AssembleResult{}, fmt.Errorf("%w: %s", ErrOutputExists, outDir)
	} else if !errors.Is(err, os.ErrNotExist) {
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

	expectedArchives := map[string]bool{}
	for _, platform := range releaseverify.SupportedPlatforms {
		goos, goarch, _ := strings.Cut(platform, "/")
		expectedArchives[releaseverify.ArchiveName(opts.Tag, goos, goarch)] = true
	}
	dirEntries, err := os.ReadDir(opts.ArchivesDir)
	if err != nil {
		return AssembleResult{}, fmt.Errorf("read archives directory: %w", err)
	}
	presentArchives := map[string]bool{}
	for _, entry := range dirEntries {
		name := entry.Name()
		if !strings.HasSuffix(name, ".tar.gz") {
			continue
		}
		if !expectedArchives[name] {
			return AssembleResult{}, fmt.Errorf("%w: unexpected or mislabeled archive %q in archives directory for tag %s", releaseverify.ErrUnexpectedArchiveEntry, name, opts.Tag)
		}
		presentArchives[name] = true
	}

	parentDir := filepath.Dir(outDir)
	if err := os.MkdirAll(parentDir, 0o755); err != nil {
		return AssembleResult{}, err
	}
	// Stage the complete output set in a hidden sibling directory on the same
	// filesystem as outDir, then publish with ONE atomic os.Rename(stageDir, outDir).
	stageDir, err := os.MkdirTemp(parentDir, ".wefty-assemble-*")
	if err != nil {
		return AssembleResult{}, err
	}
	cleanupStage := true
	defer func() {
		if cleanupStage {
			_ = os.RemoveAll(stageDir)
		}
	}()

	limits := opts.ArchiveLimits.WithDefaults()
	targets := map[string]releaseverify.TargetAsset{}
	var skillDigest *releaseverify.FileDigest
	sumEntries := map[string]string{}

	for _, platform := range releaseverify.SupportedPlatforms {
		goos, goarch, _ := strings.Cut(platform, "/")
		archiveName := releaseverify.ArchiveName(opts.Tag, goos, goarch)
		if !opts.RequireFullMatrix && !presentArchives[archiveName] {
			continue
		}
		archivePath := filepath.Join(opts.ArchivesDir, archiveName)
		if opts.beforeOpenSelected != nil {
			opts.beforeOpenSelected(archivePath)
		}

		// Open the bounded regular input file FIRST before creating any staged copy;
		// once a target is selected, any missing/vanished/read failure aborts assembly.
		inFile, _, _, err := releaseverify.OpenBoundedRegularFile(archivePath, limits.MaxCompressedBytes, "compressed archive", releaseverify.ErrCompressedLimitExceeded)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return AssembleResult{}, fmt.Errorf("%w: selected platform archive %s: %w", releaseverify.ErrMissingArchiveEntry, archiveName, err)
			}
			return AssembleResult{}, fmt.Errorf("inspect %s: %w", archiveName, err)
		}

		copyFile, err := os.OpenFile(filepath.Join(stageDir, archiveName), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
		if err != nil {
			_ = inFile.Close()
			return AssembleResult{}, err
		}

		insp, err := releaseverify.InspectOpenArchiveFile(inFile, goos, goarch, limits, copyFile)
		inCloseErr := inFile.Close()
		syncErr := copyFile.Sync()
		closeErr := copyFile.Close()
		if err == nil && inCloseErr != nil {
			err = inCloseErr
		}
		if err == nil && syncErr != nil {
			err = syncErr
		}
		if err == nil && closeErr != nil {
			err = closeErr
		}
		if err != nil {
			return AssembleResult{}, fmt.Errorf("inspect %s: %w", archiveName, err)
		}

		if skillDigest == nil {
			copySkill := insp.Skill
			skillDigest = &copySkill
		} else if *skillDigest != insp.Skill {
			return AssembleResult{}, fmt.Errorf("%w: skill digest in %s differs from other targets", releaseverify.ErrDigestMismatch, archiveName)
		}

		sumEntries[archiveName] = insp.ArchiveDigest.SHA256

		notarized := opts.AppleNotarized != nil && opts.AppleNotarized[platform]
		teamID := ""
		if notarized {
			if goos != "darwin" {
				return AssembleResult{}, fmt.Errorf("%w: apple_notarized is only valid for darwin targets, not %s", releaseverify.ErrManifestInvalid, platform)
			}
			if strings.TrimSpace(opts.AppleTeamID) == "" {
				return AssembleResult{}, fmt.Errorf("%w: apple_notarized darwin target requires non-empty apple_team_id", releaseverify.ErrManifestInvalid)
			}
			teamID = opts.AppleTeamID
		}
		targets[platform] = releaseverify.TargetAsset{
			Archive:        archiveName,
			URL:            releaseverify.FixedTagAssetURL(opts.DownloadBaseURL, opts.Tag, archiveName),
			SHA256:         insp.ArchiveDigest.SHA256,
			Size:           insp.ArchiveDigest.Size,
			AppleNotarized: notarized,
			AppleTeamID:    teamID,
			Binaries:       insp.Binaries,
		}
	}
	if len(targets) == 0 || skillDigest == nil {
		return AssembleResult{}, fmt.Errorf("%w: no release archives found to assemble", releaseverify.ErrMissingArchiveEntry)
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

	// Validate manifest invariants BEFORE signing.
	if err := releaseverify.ValidateAllManifestTargets(manifest, releaseverify.ManifestValidationOptions{
		ExpectedRepo:    opts.Repo,
		ExpectedTag:     opts.Tag,
		DownloadBaseURL: opts.DownloadBaseURL,
		AllowTestOnly:   opts.TestOnly,
	}); err != nil {
		return AssembleResult{}, fmt.Errorf("manifest pre-sign validation failed: %w", err)
	}

	sigBytes, err := releaseverify.SignSSHSig(opts.PrivateKey, rawManifest)
	if err != nil {
		return AssembleResult{}, err
	}
	// Fail-closed self-verification before writing or promoting any artifact.
	if _, err := releaseverify.VerifySSHSig(rawManifest, sigBytes, opts.TrustedKeys, opts.KeyID, publishedAt); err != nil {
		return AssembleResult{}, fmt.Errorf("self-verification of signed manifest failed: %w", err)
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

	// Write and fsync only the fixed signed-manifest and checksum sidecars into stageDir.
	metaFiles := []struct {
		name string
		data []byte
		mode os.FileMode
	}{
		{releaseverify.ManifestFilename, rawManifest, 0o644},
		{releaseverify.ManifestSignatureFilename, sigBytes, 0o644},
		{releaseverify.SHA256SumsFilename, sumBuf.Bytes(), 0o644},
	}
	for _, mf := range metaFiles {
		if err := writeSyncedFile(filepath.Join(stageDir, mf.name), mf.data, mf.mode); err != nil {
			return AssembleResult{}, err
		}
	}

	// Verify the complete staged output set and exact directory/checksum inventory
	// offline before publishing.
	if _, err := releaseverify.VerifyOfflineReleaseDir(releaseverify.OfflineVerifyOptions{
		Dir:                   stageDir,
		ExpectedRepo:          opts.Repo,
		ExpectedTag:           opts.Tag,
		DownloadBaseURL:       opts.DownloadBaseURL,
		TrustedKeys:           opts.TrustedKeys,
		ExpectedKeyID:         opts.KeyID,
		AllowTestOnly:         opts.TestOnly,
		RequireFullMatrix:     opts.RequireFullMatrix,
		VerifySHA256Sums:      true,
		RequireExactInventory: true,
		Now:                   publishedAt,
		ArchiveLimits:         opts.ArchiveLimits,
	}); err != nil {
		return AssembleResult{}, fmt.Errorf("staged release offline self-verification failed: %w", err)
	}

	if err := os.Chmod(stageDir, 0o755); err != nil {
		return AssembleResult{}, err
	}
	if dirFD, err := os.Open(stageDir); err == nil {
		_ = dirFD.Sync()
		_ = dirFD.Close()
	}

	// Publish the complete verified output set with ONE same-filesystem directory rename.
	// Because stageDir is non-empty, POSIX rename(2) atomically refuses to overwrite
	// a non-empty outDir created by a concurrent assembly.
	if err := os.Rename(stageDir, outDir); err != nil {
		if _, statErr := os.Lstat(outDir); statErr == nil {
			return AssembleResult{}, fmt.Errorf("%w: %s (%v)", ErrOutputExists, outDir, err)
		}
		return AssembleResult{}, err
	}
	cleanupStage = false

	return AssembleResult{
		Manifest:       manifest,
		ManifestPath:   filepath.Join(outDir, releaseverify.ManifestFilename),
		SignaturePath:  filepath.Join(outDir, releaseverify.ManifestSignatureFilename),
		SHA256SumsPath: filepath.Join(outDir, releaseverify.SHA256SumsFilename),
	}, nil
}

func writeSyncedFile(path string, data []byte, mode os.FileMode) error {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, mode)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return err
	}
	return f.Close()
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
	raw, err := releaseverify.ReadBoundedRegularFile(filepath.Join(repoRoot, "go.mod"), releaseverify.MaxManifestBytes, "go.mod", releaseverify.ErrManifestInvalid)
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
