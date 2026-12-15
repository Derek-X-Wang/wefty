package main

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/Derek-X-Wang/wefty/internal/releasepkg"
	"github.com/Derek-X-Wang/wefty/internal/releaseverify"
	"golang.org/x/crypto/ssh"
)

// toolArchiveLimits holds the active compressed/decompressed archive byte caps
// for release-tool subcommands (defaults to production limits; overridden only
// by small synthetic boundary tests).
var toolArchiveLimits = releaseverify.DefaultArchiveLimits()

func main() {
	if err := run(context.Background(), os.Args[1:]); err != nil {
		fmt.Fprintf(os.Stderr, "release-tool: %v\n", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string) error {
	if len(args) == 0 {
		return errors.New("usage: release-tool <build-target|assemble|verify> [flags]")
	}
	switch args[0] {
	case "build-target":
		return runBuildTarget(ctx, args[1:])
	case "assemble":
		return runAssemble(args[1:])
	case "verify":
		return runVerify(args[1:])
	default:
		return fmt.Errorf("unknown subcommand %q", args[0])
	}
}

func runBuildTarget(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("build-target", flag.ContinueOnError)
	repoRoot := fs.String("repo-root", ".", "wefty repository root")
	tag := fs.String("tag", "", "release tag (e.g. v0.2.0 or v0.0.0-test.1)")
	commit := fs.String("commit", "", "40-char lowercase hex git commit")
	goos := fs.String("goos", "", "target GOOS (darwin or linux)")
	goarch := fs.String("goarch", "", "target GOARCH (arm64 or amd64)")
	allTargets := fs.Bool("all-targets", false, "build and package all 4 supported Unix targets")
	outDir := fs.String("out-dir", "", "output directory for packaged archives")
	prebuilt := fs.String("prebuilt-dir", "", "optional directory of prebuilt binaries to archive")
	allowTest := fs.Bool("allow-test-tag", false, "allow synthetic -test.* tags")
	checkNativeVersion := fs.Bool("check-native-version", false, "execute freshly built binaries with --version when target matches host OS/arch")
	appleNotarized := fs.Bool("apple-notarized", false, "mark darwin target as Apple notarized")
	appleTeamID := fs.String("apple-team-id", "", "Apple Team ID for notarized darwin target")
	if err := fs.Parse(args); err != nil {
		return err
	}
	var platforms []string
	if *allTargets {
		if *prebuilt != "" {
			return errors.New("--prebuilt-dir cannot be combined with --all-targets")
		}
		platforms = append(platforms, releaseverify.SupportedPlatforms...)
	} else {
		platforms = []string{*goos + "/" + *goarch}
	}
	var results []releasepkg.TargetMetadata
	for _, platform := range platforms {
		targetOS, targetArch, _ := strings.Cut(platform, "/")
		meta, err := releasepkg.BuildAndPackageTarget(ctx, releasepkg.TargetBuildOptions{
			RepoRoot:            *repoRoot,
			Tag:                 *tag,
			Commit:              *commit,
			GOOS:                targetOS,
			GOARCH:              targetArch,
			OutputDir:           *outDir,
			PrebuiltBinariesDir: *prebuilt,
			AllowTestTag:        *allowTest,
			CheckNativeVersion:  *checkNativeVersion,
			AppleNotarized:      *appleNotarized && targetOS == "darwin",
			AppleTeamID:         *appleTeamID,
			ArchiveLimits:       toolArchiveLimits.WithDefaults(),
		})
		if err != nil {
			return err
		}
		results = append(results, meta)
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	return enc.Encode(results)
}

func runAssemble(args []string) error {
	fs := flag.NewFlagSet("assemble", flag.ContinueOnError)
	repoRoot := fs.String("repo-root", ".", "wefty repository root")
	repoSlug := fs.String("repo", releaseverify.DefaultRepo, "GitHub owner/repo slug")
	tag := fs.String("tag", "", "release tag")
	commit := fs.String("commit", "", "40-char lowercase hex git commit")
	downloadBase := fs.String("download-base-url", releaseverify.DefaultDownloadBaseURL, "fixed-version download base URL")
	archivesDir := fs.String("archives-dir", "", "directory containing packaged platform tarballs")
	outDir := fs.String("out-dir", "", "output directory for assembled release artifacts")
	keyID := fs.String("key-id", "wefty-test-2026", "signing key principal / key_id")
	privKeyPath := fs.String("private-key-file", "", "path to OpenSSH Ed25519 private key")
	ephemeralTestKey := fs.Bool("ephemeral-test-key", false, "generate an ephemeral Ed25519 test keypair in memory (requires --test-only)")
	testOnly := fs.Bool("test-only", false, "mark manifest test_only=true (refused by production clients)")
	requireFull := fs.Bool("require-full-matrix", false, "require all 4 Unix platform tarballs to be present")
	appleTeamID := fs.String("apple-team-id", "", "optional Apple Team ID for notarized darwin targets")
	appleNotarizedDarwin := fs.Bool("apple-notarized-darwin", false, "mark darwin targets as Apple notarized")
	if err := fs.Parse(args); err != nil {
		return err
	}
	goVer, err := releasepkg.ReadGoModVersion(*repoRoot)
	if err != nil {
		return err
	}

	var priv ed25519.PrivateKey
	var pubStr string
	switch {
	case *ephemeralTestKey:
		if !*testOnly {
			return errors.New("--ephemeral-test-key requires --test-only")
		}
		pub, generated, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			return err
		}
		sshPub, err := ssh.NewPublicKey(pub)
		if err != nil {
			return err
		}
		priv = generated
		pubStr = strings.TrimSpace(string(ssh.MarshalAuthorizedKey(sshPub)))
	case *privKeyPath != "":
		rawKey, err := releaseverify.ReadBoundedRegularFile(*privKeyPath, releaseverify.MaxSignatureBytes, "private key", releaseverify.ErrSignatureInvalid)
		if err != nil {
			return err
		}
		priv, pubStr, err = releasepkg.ParseOpenSSHPrivateKey(rawKey)
		if err != nil {
			return err
		}
	default:
		return errors.New("either --private-key-file or --ephemeral-test-key is required")
	}

	trusted := []releaseverify.TrustedKey{{
		ID:        *keyID,
		PublicKey: pubStr,
		Status:    releaseverify.KeyActive,
		Role:      releaseverify.KeyRoleRelease,
	}}
	notarized := map[string]bool{}
	if *appleNotarizedDarwin {
		notarized["darwin/arm64"] = true
		notarized["darwin/amd64"] = true
	}

	res, err := releasepkg.AssembleRelease(releasepkg.AssembleOptions{
		Repo:              *repoSlug,
		Tag:               *tag,
		Commit:            *commit,
		GoVersion:         goVer,
		PublishedAt:       time.Now().UTC(),
		DownloadBaseURL:   *downloadBase,
		KeyID:             *keyID,
		PrivateKey:        priv,
		TrustedKeys:       trusted,
		TestOnly:          *testOnly,
		RequireFullMatrix: *requireFull,
		ArchivesDir:       *archivesDir,
		OutputDir:         *outDir,
		AppleNotarized:    notarized,
		AppleTeamID:       *appleTeamID,
		ArchiveLimits:     toolArchiveLimits.WithDefaults(),
	})
	if err != nil {
		return err
	}

	// Write allowed_signers helper for test/verification scripts when --test-only is set.
	if *testOnly {
		line, err := releaseverify.AllowedSignersLine(trusted[0])
		if err != nil {
			return err
		}
		if err := os.WriteFile(filepath.Join(*outDir, "test-allowed-signers"), []byte(line+"\n"), 0o600); err != nil {
			return err
		}
	}

	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	return enc.Encode(map[string]any{
		"manifest_path":   res.ManifestPath,
		"signature_path":  res.SignaturePath,
		"sha256sums_path": res.SHA256SumsPath,
		"key_id":          *keyID,
		"public_key":      pubStr,
		"targets":         len(res.Manifest.Targets),
	})
}

func runVerify(args []string) error {
	fs := flag.NewFlagSet("verify", flag.ContinueOnError)
	dir := fs.String("dir", "", "directory containing assembled release artifacts")
	tag := fs.String("tag", "", "expected release tag")
	repoSlug := fs.String("repo", releaseverify.DefaultRepo, "expected GitHub repo")
	downloadBase := fs.String("download-base-url", releaseverify.DefaultDownloadBaseURL, "expected fixed-version download base URL")
	pubKeyFile := fs.String("public-key-file", "", "OpenSSH public key file (or allowed_signers) to trust")
	keyID := fs.String("key-id", "", "expected signing key_id")
	allowTest := fs.Bool("allow-test-only", false, "permit test_only manifests")
	requireFull := fs.Bool("require-full-matrix", false, "require all 4 supported Unix targets to be present and verified")
	verifyNegative := fs.Bool("verify-negative-controls", false, "run offline fail-closed negative controls against isolated temporary copies")
	if err := fs.Parse(args); err != nil {
		return err
	}
	pubRaw, err := releaseverify.ReadBoundedRegularFile(*pubKeyFile, releaseverify.MaxSignatureBytes, "public key", releaseverify.ErrSignatureInvalid)
	if err != nil {
		return err
	}
	pubLine := strings.TrimSpace(string(pubRaw))
	if idx := strings.Index(pubLine, "ssh-ed25519 "); idx > 0 {
		pubLine = pubLine[idx:]
	}

	expectedKey := *keyID
	if expectedKey == "" {
		rawManifest, readErr := releaseverify.ReadBoundedRegularFile(filepath.Join(*dir, releaseverify.ManifestFilename), releaseverify.MaxManifestBytes, "release manifest", releaseverify.ErrManifestInvalid)
		if readErr != nil {
			return readErr
		}
		m, parseErr := releaseverify.ParseManifestStrictly(rawManifest)
		if parseErr != nil {
			return parseErr
		}
		expectedKey = m.KeyID
	}
	trusted := []releaseverify.TrustedKey{{
		ID:        expectedKey,
		PublicKey: pubLine,
		Status:    releaseverify.KeyActive,
		Role:      releaseverify.KeyRoleRelease,
	}}

	limits := toolArchiveLimits.WithDefaults()
	verifyOpts := releaseverify.OfflineVerifyOptions{
		Dir:               *dir,
		ExpectedRepo:      *repoSlug,
		ExpectedTag:       *tag,
		DownloadBaseURL:   *downloadBase,
		TrustedKeys:       trusted,
		ExpectedKeyID:     expectedKey,
		AllowTestOnly:     *allowTest,
		RequireFullMatrix: *requireFull,
		ArchiveLimits:     limits,
	}
	res, err := releaseverify.VerifyOfflineReleaseDir(verifyOpts)
	if err != nil {
		return err
	}

	ranNegativeControls := false
	if *verifyNegative {
		if err := runOfflineNegativeControls(*dir, res.Manifest, verifyOpts); err != nil {
			return err
		}
		ranNegativeControls = true
	}

	fmt.Printf("verified %s (%d targets, key_id=%s, test_only=%t, full_matrix=%t, roles=%s, sums=%t, negative_controls=%t)\n",
		res.Manifest.Tag,
		len(res.Manifest.Targets),
		res.Manifest.KeyID,
		res.Manifest.TestOnly,
		*requireFull,
		strings.Join(res.RolesVerified, ","),
		res.SumsVerified,
		ranNegativeControls,
	)
	return nil
}

// runOfflineNegativeControls validates fail-closed offline verification error
// categories against isolated temporary copies without any HTTP server or extraction.
func runOfflineNegativeControls(srcDir string, manifest releaseverify.Manifest, baseOpts releaseverify.OfflineVerifyOptions) error {
	rawManifest, err := releaseverify.ReadBoundedRegularFile(filepath.Join(srcDir, releaseverify.ManifestFilename), releaseverify.MaxManifestBytes, "release manifest", releaseverify.ErrManifestInvalid)
	if err != nil {
		return err
	}
	rawSig, err := releaseverify.ReadBoundedRegularFile(filepath.Join(srcDir, releaseverify.ManifestSignatureFilename), releaseverify.MaxSignatureBytes, "release manifest signature", releaseverify.ErrSignatureInvalid)
	if err != nil {
		return err
	}

	platforms := make([]string, 0, len(manifest.Targets))
	for p := range manifest.Targets {
		platforms = append(platforms, p)
	}
	sort.Strings(platforms)
	if len(platforms) == 0 {
		return errors.New("negative controls require at least one target")
	}
	sampleTarget := manifest.Targets[platforms[0]]

	tmp, err := os.MkdirTemp("", "wefty-offline-neg-*")
	if err != nil {
		return err
	}
	defer os.RemoveAll(tmp)

	// Negative 1: tampered manifest fails signature verification.
	d1 := filepath.Join(tmp, "tampered-manifest")
	if err := os.MkdirAll(d1, 0o700); err != nil {
		return err
	}
	tamperedCommit := strings.Repeat("0", 40)
	if manifest.Commit == tamperedCommit {
		tamperedCommit = strings.Repeat("1", 40)
	}
	tamperedManifest := bytes.Replace(rawManifest, []byte(manifest.Commit), []byte(tamperedCommit), 1)
	if err := os.WriteFile(filepath.Join(d1, releaseverify.ManifestFilename), tamperedManifest, 0o600); err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(d1, releaseverify.ManifestSignatureFilename), rawSig, 0o600); err != nil {
		return err
	}
	o1 := baseOpts
	o1.Dir = d1
	o1.RequireFullMatrix = false
	if _, err := releaseverify.VerifyOfflineReleaseDir(o1); !errors.Is(err, releaseverify.ErrSignatureInvalid) {
		return fmt.Errorf("negative control failed (tampered manifest): want ErrSignatureInvalid, got %v", err)
	}

	// Negative 2: tampered archive fails via streaming bounded copy with 1 flipped byte.
	d2 := filepath.Join(tmp, "tampered-archive")
	if err := os.MkdirAll(d2, 0o700); err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(d2, releaseverify.ManifestFilename), rawManifest, 0o600); err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(d2, releaseverify.ManifestSignatureFilename), rawSig, 0o600); err != nil {
		return err
	}
	for _, p := range platforms {
		t := manifest.Targets[p]
		srcPath := filepath.Join(srcDir, t.Archive)
		dstPath := filepath.Join(d2, t.Archive)
		limit := baseOpts.ArchiveLimits.WithDefaults().MaxCompressedBytes
		if t.Size > 0 && t.Size < limit {
			limit = t.Size
		}
		flipFirst := t.Archive == sampleTarget.Archive
		if err := copyBoundedArchiveForTest(srcPath, dstPath, limit, flipFirst); err != nil {
			return err
		}
	}
	o2 := baseOpts
	o2.Dir = d2
	o2.RequireFullMatrix = false
	if _, err := releaseverify.VerifyOfflineReleaseDir(o2); err == nil || (!errors.Is(err, releaseverify.ErrDigestMismatch) && !errors.Is(err, releaseverify.ErrArchiveTrailerInvalid)) {
		return fmt.Errorf("negative control failed (tampered archive): want ErrDigestMismatch or ErrArchiveTrailerInvalid, got %v", err)
	}

	// Negative 3: untrusted key fails signature verification.
	otherPub, _, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return err
	}
	otherSSH, err := ssh.NewPublicKey(otherPub)
	if err != nil {
		return err
	}
	o3 := baseOpts
	o3.TrustedKeys = []releaseverify.TrustedKey{{
		ID:        baseOpts.ExpectedKeyID,
		PublicKey: strings.TrimSpace(string(ssh.MarshalAuthorizedKey(otherSSH))),
		Status:    releaseverify.KeyActive,
		Role:      releaseverify.KeyRoleRelease,
	}}
	if _, err := releaseverify.VerifyOfflineReleaseDir(o3); !errors.Is(err, releaseverify.ErrSignatureInvalid) {
		return fmt.Errorf("negative control failed (untrusted key): want ErrSignatureInvalid, got %v", err)
	}

	// Negative 4: mismatched requested tag fails manifest identity validation.
	o4 := baseOpts
	o4.ExpectedTag = "v9.9.9"
	if manifest.Tag == o4.ExpectedTag {
		o4.ExpectedTag = "v9.9.8"
	}
	if _, err := releaseverify.VerifyOfflineReleaseDir(o4); !errors.Is(err, releaseverify.ErrManifestInvalid) {
		return fmt.Errorf("negative control failed (wrong tag): want ErrManifestInvalid, got %v", err)
	}

	// Negative 5: unsupported Windows target in manifest fails closed.
	winManifest := manifest
	winManifest.Targets = map[string]releaseverify.TargetAsset{"windows/amd64": sampleTarget}
	if err := releaseverify.ValidateAllManifestTargets(winManifest, releaseverify.ManifestValidationOptions{
		ExpectedRepo:    baseOpts.ExpectedRepo,
		ExpectedTag:     baseOpts.ExpectedTag,
		DownloadBaseURL: baseOpts.DownloadBaseURL,
		AllowTestOnly:   baseOpts.AllowTestOnly,
	}); !errors.Is(err, releaseverify.ErrUnsupportedPlatform) {
		return fmt.Errorf("negative control failed (windows target): want ErrUnsupportedPlatform, got %v", err)
	}

	// Negative 6: empty targets map fails manifest validation.
	emptyManifest := manifest
	emptyManifest.Targets = map[string]releaseverify.TargetAsset{}
	if err := releaseverify.ValidateAllManifestTargets(emptyManifest, releaseverify.ManifestValidationOptions{
		ExpectedRepo:    baseOpts.ExpectedRepo,
		ExpectedTag:     baseOpts.ExpectedTag,
		DownloadBaseURL: baseOpts.DownloadBaseURL,
		AllowTestOnly:   baseOpts.AllowTestOnly,
	}); !errors.Is(err, releaseverify.ErrManifestInvalid) {
		return fmt.Errorf("negative control failed (empty targets): want ErrManifestInvalid, got %v", err)
	}

	return nil
}

func copyBoundedArchiveForTest(srcPath, dstPath string, limit int64, flipFirstByte bool) error {
	f, limited, _, err := releaseverify.OpenBoundedRegularFile(srcPath, limit, "compressed archive", releaseverify.ErrCompressedLimitExceeded)
	if err != nil {
		return err
	}
	defer f.Close()
	out, err := os.OpenFile(dstPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	var dst io.Writer = out
	if flipFirstByte {
		dst = &flipFirstByteWriter{w: out}
	}
	_, copyErr := io.Copy(dst, limited)
	closeErr := out.Close()
	if copyErr != nil {
		return copyErr
	}
	return closeErr
}

type flipFirstByteWriter struct {
	w       io.Writer
	flipped bool
}

func (f *flipFirstByteWriter) Write(p []byte) (int, error) {
	if !f.flipped && len(p) > 0 {
		buf := append([]byte(nil), p...)
		buf[0] ^= 0xff
		f.flipped = true
		return f.w.Write(buf)
	}
	return f.w.Write(p)
}
