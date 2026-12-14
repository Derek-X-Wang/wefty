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
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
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

func effectiveToolArchiveLimits() releaseverify.ArchiveLimits {
	limits := toolArchiveLimits
	d := releaseverify.DefaultArchiveLimits()
	if limits.MaxCompressedBytes <= 0 {
		limits.MaxCompressedBytes = d.MaxCompressedBytes
	}
	if limits.MaxDecompressedBytes <= 0 {
		limits.MaxDecompressedBytes = d.MaxDecompressedBytes
	}
	if limits.MaxEntryBytes <= 0 {
		limits.MaxEntryBytes = d.MaxEntryBytes
	}
	return limits
}

type corruptFirstByteWriter struct {
	w         io.Writer
	corrupted bool
}

func (c *corruptFirstByteWriter) Write(p []byte) (int, error) {
	if !c.corrupted && len(p) > 0 {
		buf := append([]byte(nil), p...)
		buf[0] ^= 0xff
		c.corrupted = true
		return c.w.Write(buf)
	}
	return c.w.Write(p)
}

func main() {
	if err := run(context.Background(), os.Args[1:]); err != nil {
		fmt.Fprintf(os.Stderr, "release-tool: %v\n", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string) error {
	if len(args) == 0 {
		return errors.New("usage: release-tool <build-target|assemble|verify|verify-native> [flags]")
	}
	switch args[0] {
	case "build-target":
		return runBuildTarget(ctx, args[1:])
	case "assemble":
		return runAssemble(args[1:])
	case "verify":
		return runVerify(ctx, args[1:])
	case "verify-native":
		return runVerifyNative(ctx, args[1:])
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
			AppleNotarized:      *appleNotarized && targetOS == "darwin",
			AppleTeamID:         *appleTeamID,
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
		rawKey, err := releaseverify.ReadBoundedRegularFile(*privKeyPath, releaseverify.MaxSignatureBytes, "private key")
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

func runVerify(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("verify", flag.ContinueOnError)
	dir := fs.String("dir", "", "directory containing assembled release artifacts")
	tag := fs.String("tag", "", "expected release tag")
	repoSlug := fs.String("repo", releaseverify.DefaultRepo, "expected GitHub repo")
	downloadBase := fs.String("download-base-url", releaseverify.DefaultDownloadBaseURL, "expected fixed-version download base URL")
	pubKeyFile := fs.String("public-key-file", "", "OpenSSH public key file (or allowed_signers) to trust")
	keyID := fs.String("key-id", "", "expected signing key_id")
	allowTest := fs.Bool("allow-test-only", false, "permit test_only manifests")
	verifyMatrix := fs.Bool("verify-all-targets", false, "exercise releaseverify.Client.DownloadAndStage across all targets and both roles via isolated loopback HTTP")
	verifyNegative := fs.Bool("verify-negative-controls", false, "exercise tampered manifest/archive/tag/key fail-closed controls on the isolated loopback copy")
	if err := fs.Parse(args); err != nil {
		return err
	}
	rawManifest, err := releaseverify.ReadBoundedRegularFile(filepath.Join(*dir, releaseverify.ManifestFilename), releaseverify.MaxManifestBytes, "release manifest")
	if err != nil {
		return err
	}
	rawSig, err := releaseverify.ReadBoundedRegularFile(filepath.Join(*dir, releaseverify.ManifestSignatureFilename), releaseverify.MaxSignatureBytes, "release manifest signature")
	if err != nil {
		return err
	}
	pubRaw, err := releaseverify.ReadBoundedRegularFile(*pubKeyFile, releaseverify.MaxSignatureBytes, "public key")
	if err != nil {
		return err
	}
	pubLine := strings.TrimSpace(string(pubRaw))
	if idx := strings.Index(pubLine, "ssh-ed25519 "); idx > 0 {
		pubLine = pubLine[idx:]
	}
	manifest, err := releaseverify.ParseManifestStrictly(rawManifest)
	if err != nil {
		return err
	}
	expectedKey := *keyID
	if expectedKey == "" {
		expectedKey = manifest.KeyID
	}
	trusted := []releaseverify.TrustedKey{{
		ID:        expectedKey,
		PublicKey: pubLine,
		Status:    releaseverify.KeyActive,
		Role:      releaseverify.KeyRoleRelease,
	}}
	if _, err := releaseverify.VerifySSHSig(rawManifest, rawSig, trusted, manifest.KeyID, time.Now()); err != nil {
		return err
	}
	if err := releaseverify.ValidateAllManifestTargets(manifest, releaseverify.ManifestValidationOptions{
		ExpectedRepo:    *repoSlug,
		ExpectedTag:     *tag,
		DownloadBaseURL: *downloadBase,
		AllowTestOnly:   *allowTest,
	}); err != nil {
		return err
	}

	ranMatrix := false
	ranNegativeControls := false
	if *verifyMatrix || *verifyNegative {
		var err error
		ranMatrix, ranNegativeControls, err = verifyOverLoopback(ctx, *dir, *repoSlug, *tag, trusted, *allowTest, *verifyMatrix, *verifyNegative)
		if err != nil {
			return err
		}
	}

	fmt.Printf("verified %s (%d targets, key_id=%s, test_only=%t, matrix_e2e=%t, negative_controls=%t)\n",
		manifest.Tag, len(manifest.Targets), manifest.KeyID, manifest.TestOnly, ranMatrix, ranNegativeControls)
	return nil
}

// runVerifyNative exercises an ephemeral test-signed manifest + loopback
// releaseverify.Client.DownloadAndStage against one newly built platform archive
// on its native build runner, proving both control-plane and join role extraction,
// Mach-O/ELF headers, inner digests, and live `--version` execution on actual binaries.
func runVerifyNative(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("verify-native", flag.ContinueOnError)
	repoRoot := fs.String("repo-root", ".", "wefty repository root")
	archivesDir := fs.String("archives-dir", "", "directory containing the built platform archive")
	tag := fs.String("tag", "", "release tag")
	commit := fs.String("commit", "", "40-char lowercase hex git commit")
	goos := fs.String("goos", runtime.GOOS, "target GOOS")
	goarch := fs.String("goarch", runtime.GOARCH, "target GOARCH")
	execVersion := fs.Bool("exec-version", true, "execute staged native binaries with --version and assert exact tag output")
	if err := fs.Parse(args); err != nil {
		return err
	}
	goVer, err := releasepkg.ReadGoModVersion(*repoRoot)
	if err != nil {
		return err
	}
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return err
	}
	sshPub, err := ssh.NewPublicKey(pub)
	if err != nil {
		return err
	}
	trusted := []releaseverify.TrustedKey{{
		ID:        "wefty-native-ci-ephemeral",
		PublicKey: strings.TrimSpace(string(ssh.MarshalAuthorizedKey(sshPub))),
		Status:    releaseverify.KeyActive,
		Role:      releaseverify.KeyRoleRelease,
	}}

	tmp, err := os.MkdirTemp("", "wefty-native-verify-*")
	if err != nil {
		return err
	}
	defer os.RemoveAll(tmp)

	serveDir := filepath.Join(tmp, "serve")
	if err := os.MkdirAll(serveDir, 0o700); err != nil {
		return err
	}

	limits := effectiveToolArchiveLimits()
	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rel := strings.TrimPrefix(r.URL.Path, "/download/"+*tag+"/")
		if rel == r.URL.Path || strings.Contains(rel, "/") || strings.Contains(rel, "..") {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		maxBytes := limits.MaxCompressedBytes
		kind := "compressed archive"
		switch rel {
		case releaseverify.ManifestFilename:
			maxBytes = releaseverify.MaxManifestBytes
			kind = "release manifest"
		case releaseverify.ManifestSignatureFilename:
			maxBytes = releaseverify.MaxSignatureBytes
			kind = "release manifest signature"
		}
		f, limited, _, openErr := releaseverify.OpenBoundedRegularFile(filepath.Join(serveDir, rel), maxBytes, kind)
		if openErr != nil {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		defer f.Close()
		w.WriteHeader(http.StatusOK)
		_, _ = io.Copy(w, limited)
	}))
	defer srv.Close()

	// Copy only the target archive into an isolated single-target dir via bounded stream copy.
	singleArchiveDir := filepath.Join(tmp, "single-archive")
	if err := os.MkdirAll(singleArchiveDir, 0o700); err != nil {
		return err
	}
	archiveName := releaseverify.ArchiveName(*tag, *goos, *goarch)
	if _, err := releaseverify.CopyBoundedRegularFile(
		filepath.Join(*archivesDir, archiveName),
		filepath.Join(singleArchiveDir, archiveName),
		limits.MaxCompressedBytes,
		0o600,
		"compressed archive",
	); err != nil {
		return fmt.Errorf("copy %s: %w", archiveName, err)
	}

	if _, err := releasepkg.AssembleRelease(releasepkg.AssembleOptions{
		Repo:            releaseverify.DefaultRepo,
		Tag:             *tag,
		Commit:          *commit,
		GoVersion:       goVer,
		PublishedAt:     time.Now().UTC(),
		DownloadBaseURL: srv.URL + "/download",
		KeyID:           trusted[0].ID,
		PrivateKey:      priv,
		TrustedKeys:     trusted,
		TestOnly:        true,
		ArchivesDir:     singleArchiveDir,
		OutputDir:       serveDir,
		ArchiveLimits:   limits,
	}); err != nil {
		return err
	}

	client := &releaseverify.Client{
		Repo:              releaseverify.DefaultRepo,
		DownloadBaseURL:   srv.URL + "/download",
		Keys:              trusted,
		GOOS:              *goos,
		GOARCH:            *goarch,
		AllowTestOnly:     true,
		AllowLoopbackHTTP: true,
		ArchiveLimits:     limits,
	}

	for _, role := range []struct {
		name string
		bins []string
	}{
		{"control-plane", releaseverify.AllReleaseBinaries},
		{"join", []string{"wefty", "wefty-agent"}},
	} {
		stage := filepath.Join(tmp, "stage-"+role.name)
		binDir := filepath.Join(stage, "bins")
		skillDir := filepath.Join(stage, "skills")
		workDir := filepath.Join(stage, "work")
		for _, d := range []string{binDir, skillDir, workDir} {
			if err := os.MkdirAll(d, 0o700); err != nil {
				return err
			}
		}
		if _, err := client.DownloadAndStage(ctx, releaseverify.StageRequest{
			Tag:              *tag,
			RequiredBinaries: role.bins,
			BinariesDir:      binDir,
			SkillsDir:        skillDir,
			WorkDir:          workDir,
		}); err != nil {
			return fmt.Errorf("role %s stage failed: %w", role.name, err)
		}
		if err := assertRoleStagingContents(binDir, skillDir, role.name, role.bins); err != nil {
			return err
		}
		if *execVersion && *goos == runtime.GOOS && *goarch == runtime.GOARCH {
			for _, bin := range role.bins {
				cmd := exec.CommandContext(ctx, filepath.Join(binDir, bin), "--version")
				cmd.Env = []string{"HOME=" + stage, "PATH=/usr/bin:/bin"}
				out, err := cmd.CombinedOutput()
				if err != nil {
					return fmt.Errorf("native %s --version failed: %w: %s", bin, err, strings.TrimSpace(string(out)))
				}
				if got := strings.TrimSpace(string(out)); got != *tag {
					return fmt.Errorf("native %s --version = %q, want %q", bin, got, *tag)
				}
			}
		}
	}
	fmt.Printf("verified native %s/%s (%s, control-plane+join roles, exec_version=%t)\n", *goos, *goarch, *tag, *execVersion && *goos == runtime.GOOS && *goarch == runtime.GOARCH)
	return nil
}

func verifyOverLoopback(ctx context.Context, assembledDir, repoSlug, tag string, trusted []releaseverify.TrustedKey, allowTest, runMatrix, runNegatives bool) (bool, bool, error) {
	limits := effectiveToolArchiveLimits()
	rawManifest, err := releaseverify.ReadBoundedRegularFile(filepath.Join(assembledDir, releaseverify.ManifestFilename), releaseverify.MaxManifestBytes, "release manifest")
	if err != nil {
		return false, false, err
	}
	rawSig, err := releaseverify.ReadBoundedRegularFile(filepath.Join(assembledDir, releaseverify.ManifestSignatureFilename), releaseverify.MaxSignatureBytes, "release manifest signature")
	if err != nil {
		return false, false, err
	}
	manifest, err := releaseverify.ParseManifestStrictly(rawManifest)
	if err != nil {
		return false, false, err
	}

	// Re-sign an isolated copy bound to our local loopback server URL using an
	// ephemeral key so DownloadAndStage exercises full HTTP + signature + hash +
	// confined extraction + Mach-O/ELF header + role checks against the exact
	// real archives produced by the matrix.
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return false, false, err
	}
	sshPub, err := ssh.NewPublicKey(pub)
	if err != nil {
		return false, false, err
	}
	loopbackKey := releaseverify.TrustedKey{
		ID:        "wefty-loopback-verify",
		PublicKey: strings.TrimSpace(string(ssh.MarshalAuthorizedKey(sshPub))),
		Status:    releaseverify.KeyActive,
		Role:      releaseverify.KeyRoleRelease,
	}

	type boundedArchiveRef struct {
		path     string
		maxBytes int64
	}
	assets := map[string][]byte{}
	archiveRefs := map[string]boundedArchiveRef{}
	corruptArchiveURL := ""
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if body, ok := assets[r.URL.Path]; ok {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(body)
			return
		}
		if ref, ok := archiveRefs[r.URL.Path]; ok {
			f, limited, _, openErr := releaseverify.OpenBoundedRegularFile(ref.path, ref.maxBytes, "compressed archive")
			if openErr != nil {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			defer f.Close()
			w.WriteHeader(http.StatusOK)
			var dst io.Writer = w
			if r.URL.Path == corruptArchiveURL {
				dst = &corruptFirstByteWriter{w: w}
			}
			_, _ = io.Copy(dst, limited)
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()

	loopManifest := manifest
	loopManifest.KeyID = loopbackKey.ID
	loopManifest.Targets = make(map[string]releaseverify.TargetAsset, len(manifest.Targets))
	manifestPlatforms := make([]string, 0, len(manifest.Targets))
	for platform := range manifest.Targets {
		manifestPlatforms = append(manifestPlatforms, platform)
	}
	sort.Strings(manifestPlatforms)
	for _, platform := range manifestPlatforms {
		target := manifest.Targets[platform]
		target.URL = releaseverify.FixedTagAssetURL(srv.URL+"/download", tag, target.Archive)
		loopManifest.Targets[platform] = target
		archiveLimit := limits.MaxCompressedBytes
		if target.Size > 0 && target.Size < archiveLimit {
			archiveLimit = target.Size
		}
		archivePath := filepath.Join(assembledDir, target.Archive)
		// Validate regular-file and compressed byte limit upfront before any read/serve.
		f, _, _, openErr := releaseverify.OpenBoundedRegularFile(archivePath, archiveLimit, "compressed archive")
		if openErr != nil {
			return false, false, fmt.Errorf("open %s: %w", target.Archive, openErr)
		}
		_ = f.Close()
		archiveRefs["/download/"+tag+"/"+target.Archive] = boundedArchiveRef{
			path:     archivePath,
			maxBytes: archiveLimit,
		}
	}
	loopRawManifest, err := json.MarshalIndent(loopManifest, "", "  ")
	if err != nil {
		return false, false, err
	}
	loopRawManifest = append(loopRawManifest, '\n')
	loopSig, err := releaseverify.SignSSHSig(priv, loopRawManifest)
	if err != nil {
		return false, false, err
	}
	assets["/download/"+tag+"/"+releaseverify.ManifestFilename] = loopRawManifest
	assets["/download/"+tag+"/"+releaseverify.ManifestSignatureFilename] = loopSig

	// Confirm original manifest signature also verified against caller's trusted key.
	if _, err := releaseverify.VerifySSHSig(rawManifest, rawSig, trusted, manifest.KeyID, time.Now()); err != nil {
		return false, false, err
	}

	tmp, err := os.MkdirTemp("", "wefty-matrix-verify-*")
	if err != nil {
		return false, false, err
	}
	defer os.RemoveAll(tmp)

	ranMatrix := false
	if runMatrix {
		for _, platform := range releaseverify.SupportedPlatforms {
			if _, ok := loopManifest.Targets[platform]; !ok {
				return false, false, fmt.Errorf("assembled matrix missing required platform %s", platform)
			}
			goos, goarch, _ := strings.Cut(platform, "/")
			client := &releaseverify.Client{
				Repo:              repoSlug,
				DownloadBaseURL:   srv.URL + "/download",
				Keys:              []releaseverify.TrustedKey{loopbackKey},
				GOOS:              goos,
				GOARCH:            goarch,
				AllowTestOnly:     allowTest,
				AllowLoopbackHTTP: true,
				ArchiveLimits:     limits,
			}
			for _, role := range []struct {
				name string
				bins []string
			}{
				{"control-plane", releaseverify.AllReleaseBinaries},
				{"join", []string{"wefty", "wefty-agent"}},
			} {
				stage := filepath.Join(tmp, goos+"-"+goarch+"-"+role.name)
				binDir := filepath.Join(stage, "bins")
				skillDir := filepath.Join(stage, "skills")
				workDir := filepath.Join(stage, "work")
				for _, d := range []string{binDir, skillDir, workDir} {
					if err := os.MkdirAll(d, 0o700); err != nil {
						return false, false, err
					}
				}
				if _, err := client.DownloadAndStage(ctx, releaseverify.StageRequest{
					Tag:              tag,
					RequiredBinaries: role.bins,
					BinariesDir:      binDir,
					SkillsDir:        skillDir,
					WorkDir:          workDir,
				}); err != nil {
					return false, false, fmt.Errorf("matrix verify %s (%s): %w", platform, role.name, err)
				}
				if err := assertRoleStagingContents(binDir, skillDir, role.name, role.bins); err != nil {
					return false, false, fmt.Errorf("matrix verify %s (%s): %w", platform, role.name, err)
				}
			}
		}
		ranMatrix = true
	}

	ranNegatives := false
	if runNegatives {
		if len(manifestPlatforms) == 0 {
			return ranMatrix, false, errors.New("cannot run negative controls on manifest with no targets")
		}
		negPlatform := manifestPlatforms[0]
		negOS, negArch, _ := strings.Cut(negPlatform, "/")
		makeStage := func(label string) (string, string, string, error) {
			s := filepath.Join(tmp, "neg-"+label)
			b, sk, w := filepath.Join(s, "bins"), filepath.Join(s, "skills"), filepath.Join(s, "work")
			for _, d := range []string{b, sk, w} {
				if err := os.MkdirAll(d, 0o700); err != nil {
					return "", "", "", err
				}
			}
			return b, sk, w, nil
		}
		negClient := &releaseverify.Client{
			Repo:              repoSlug,
			DownloadBaseURL:   srv.URL + "/download",
			Keys:              []releaseverify.TrustedKey{loopbackKey},
			GOOS:              negOS,
			GOARCH:            negArch,
			AllowTestOnly:     allowTest,
			AllowLoopbackHTTP: true,
			ArchiveLimits:     limits,
		}

		// Negative 1: tampered manifest fails signature before extraction.
		origManifest := assets["/download/"+tag+"/"+releaseverify.ManifestFilename]
		tamperedCommit := strings.Repeat("0", 40)
		if manifest.Commit == tamperedCommit {
			tamperedCommit = strings.Repeat("1", 40)
		}
		assets["/download/"+tag+"/"+releaseverify.ManifestFilename] = bytes.Replace(origManifest, []byte(manifest.Commit), []byte(tamperedCommit), 1)
		b, sk, w, err := makeStage("tampered-manifest")
		if err != nil {
			return ranMatrix, false, err
		}
		if _, err := negClient.DownloadAndStage(ctx, releaseverify.StageRequest{Tag: tag, RequiredBinaries: releaseverify.AllReleaseBinaries, BinariesDir: b, SkillsDir: sk, WorkDir: w}); err == nil {
			return ranMatrix, false, errors.New("negative control failed: tampered manifest was accepted")
		}
		assets["/download/"+tag+"/"+releaseverify.ManifestFilename] = origManifest

		// Negative 2: tampered archive fails SHA-256 before extraction (streamed, no whole-file read).
		archiveKey := "/download/" + tag + "/" + releaseverify.ArchiveName(tag, negOS, negArch)
		corruptArchiveURL = archiveKey
		b, sk, w, err = makeStage("tampered-archive")
		if err != nil {
			return ranMatrix, false, err
		}
		if _, err := negClient.DownloadAndStage(ctx, releaseverify.StageRequest{Tag: tag, RequiredBinaries: releaseverify.AllReleaseBinaries, BinariesDir: b, SkillsDir: sk, WorkDir: w}); err == nil {
			return ranMatrix, false, errors.New("negative control failed: tampered archive was accepted")
		}
		if entries, _ := os.ReadDir(b); len(entries) != 0 {
			return ranMatrix, false, errors.New("negative control failed: tampered archive extracted files")
		}
		corruptArchiveURL = ""

		// Negative 3: wrong/untrusted key fails verification.
		wrongClient := *negClient
		wrongClient.Keys = trusted // different key than loopbackKey
		b, sk, w, err = makeStage("wrong-key")
		if err != nil {
			return ranMatrix, false, err
		}
		if _, err := wrongClient.DownloadAndStage(ctx, releaseverify.StageRequest{Tag: tag, RequiredBinaries: releaseverify.AllReleaseBinaries, BinariesDir: b, SkillsDir: sk, WorkDir: w}); err == nil {
			return ranMatrix, false, errors.New("negative control failed: untrusted key was accepted")
		}

		// Negative 4: signed manifest served under a mismatched requested tag fails identity validation.
		wrongTag := "v9.9.9"
		if tag == wrongTag {
			wrongTag = "v9.9.8"
		}
		assets["/download/"+wrongTag+"/"+releaseverify.ManifestFilename] = loopRawManifest
		assets["/download/"+wrongTag+"/"+releaseverify.ManifestSignatureFilename] = loopSig
		b, sk, w, err = makeStage("wrong-tag")
		if err != nil {
			return ranMatrix, false, err
		}
		if _, err := negClient.DownloadAndStage(ctx, releaseverify.StageRequest{Tag: wrongTag, RequiredBinaries: releaseverify.AllReleaseBinaries, BinariesDir: b, SkillsDir: sk, WorkDir: w}); err == nil {
			return ranMatrix, false, errors.New("negative control failed: mismatched tag identity was accepted")
		}
		delete(assets, "/download/"+wrongTag+"/"+releaseverify.ManifestFilename)
		delete(assets, "/download/"+wrongTag+"/"+releaseverify.ManifestSignatureFilename)

		// Negative 5: unsupported platform (Windows) fails closed before extraction.
		winClient := *negClient
		winClient.GOOS = "windows"
		winClient.GOARCH = "amd64"
		b, sk, w, err = makeStage("wrong-platform")
		if err != nil {
			return ranMatrix, false, err
		}
		if _, err := winClient.DownloadAndStage(ctx, releaseverify.StageRequest{Tag: tag, RequiredBinaries: releaseverify.AllReleaseBinaries, BinariesDir: b, SkillsDir: sk, WorkDir: w}); err == nil {
			return ranMatrix, false, errors.New("negative control failed: unsupported windows/amd64 target was accepted")
		}
		ranNegatives = true
	}

	return ranMatrix, ranNegatives, nil
}

func assertRoleStagingContents(binDir, skillDir, roleName string, wantBins []string) error {
	entries, err := os.ReadDir(binDir)
	if err != nil {
		return err
	}
	if len(entries) != len(wantBins) {
		return fmt.Errorf("role %s staged %d binaries, want %d", roleName, len(entries), len(wantBins))
	}
	for _, bin := range wantBins {
		if _, err := os.Stat(filepath.Join(binDir, bin)); err != nil {
			return fmt.Errorf("role %s missing staged binary %s: %w", roleName, bin, err)
		}
	}
	if roleName == "join" {
		for _, forbidden := range []string{"wefty-l1", "wefty-l3"} {
			if _, err := os.Stat(filepath.Join(binDir, forbidden)); !os.IsNotExist(err) {
				return fmt.Errorf("join role must not stage %s", forbidden)
			}
		}
	}
	if _, err := os.Stat(filepath.Join(skillDir, "wefty", "SKILL.md")); err != nil {
		return fmt.Errorf("role %s missing staged skill: %w", roleName, err)
	}
	return nil
}
