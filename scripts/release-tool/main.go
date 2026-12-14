package main

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/Derek-X-Wang/wefty/internal/releasepkg"
	"github.com/Derek-X-Wang/wefty/internal/releaseverify"
	"golang.org/x/crypto/ssh"
)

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
	installTemplate := fs.String("install-template", "", "path to repo install.sh to render with pinned version and allowed_signers")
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
		rawKey, err := os.ReadFile(*privKeyPath)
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
		InstallTemplate:   *installTemplate,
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
		"manifest_path":       res.ManifestPath,
		"signature_path":      res.SignaturePath,
		"sha256sums_path":     res.SHA256SumsPath,
		"install_script_path": res.InstallScriptPath,
		"key_id":              *keyID,
		"public_key":          pubStr,
		"targets":             len(res.Manifest.Targets),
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
	if err := fs.Parse(args); err != nil {
		return err
	}
	rawManifest, err := os.ReadFile(filepath.Join(*dir, releaseverify.ManifestFilename))
	if err != nil {
		return err
	}
	rawSig, err := os.ReadFile(filepath.Join(*dir, releaseverify.ManifestSignatureFilename))
	if err != nil {
		return err
	}
	pubRaw, err := os.ReadFile(*pubKeyFile)
	if err != nil {
		return err
	}
	pubLine := strings.TrimSpace(string(pubRaw))
	// Accept either raw "ssh-ed25519 ..." or allowed_signers "<principal> namespaces=... ssh-ed25519 ..."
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
	for platform := range manifest.Targets {
		goos, goarch, _ := strings.Cut(platform, "/")
		if _, err := releaseverify.ValidateManifest(manifest, releaseverify.ManifestValidationOptions{
			ExpectedRepo:    *repoSlug,
			ExpectedTag:     *tag,
			DownloadBaseURL: *downloadBase,
			AllowTestOnly:   *allowTest,
			GOOS:            goos,
			GOARCH:          goarch,
		}); err != nil {
			return fmt.Errorf("target %s: %w", platform, err)
		}
	}
	fmt.Printf("verified %s (%d targets, key_id=%s, test_only=%t)\n", manifest.Tag, len(manifest.Targets), manifest.KeyID, manifest.TestOnly)
	return nil
}
