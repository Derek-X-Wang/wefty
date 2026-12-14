package main

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"testing"

	"github.com/Derek-X-Wang/wefty/internal/releaseverify"
	"github.com/Derek-X-Wang/wefty/internal/serviceplan"
	"golang.org/x/crypto/ssh"
)

type releaseFixtureServer struct {
	server    *httptest.Server
	priv      ed25519.PrivateKey
	key       releaseverify.TrustedKey
	latestTag string
	assets    map[string][]byte
	requests  []string
}

func newReleaseFixtureServer(t *testing.T) *releaseFixtureServer {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	sshPub, err := ssh.NewPublicKey(pub)
	if err != nil {
		t.Fatal(err)
	}
	rf := &releaseFixtureServer{
		priv: priv,
		key: releaseverify.TrustedKey{
			ID:        "wefty-test-2026",
			PublicKey: strings.TrimSpace(string(ssh.MarshalAuthorizedKey(sshPub))),
			Status:    releaseverify.KeyActive,
			Role:      releaseverify.KeyRoleRelease,
		},
		assets: map[string][]byte{},
	}
	rf.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rf.requests = append(rf.requests, r.URL.Path)
		if r.URL.Path == "/repos/"+releaseverify.DefaultRepo+"/releases/latest" {
			if rf.latestTag == "" {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"tag_name":   rf.latestTag,
				"draft":      false,
				"prerelease": false,
			})
			return
		}
		if body, ok := rf.assets[r.URL.Path]; ok {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(body)
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	t.Cleanup(rf.server.Close)
	return rf
}

func (rf *releaseFixtureServer) clientFor(goos, goarch string) *releaseverify.Client {
	return &releaseverify.Client{
		Repo:                releaseverify.DefaultRepo,
		APIBaseURL:          rf.server.URL,
		DownloadBaseURL:     rf.server.URL + "/download",
		Keys:                []releaseverify.TrustedKey{rf.key},
		GOOS:                goos,
		GOARCH:              goarch,
		AllowLoopbackHTTP:   true,
		SkipExecHeaderCheck: true,
	}
}

func (rf *releaseFixtureServer) publishRelease(t *testing.T, tag, goos, goarch, rolePreflight, skillContent string, extraUnsafeEntry *tar.Header) (releaseverify.Manifest, string) {
	t.Helper()
	binScript := func(name string) []byte {
		if rolePreflight != "" {
			return []byte("#!/bin/sh\nif [ \"$1\" = --profile-preflight ]; then echo profile-readable " + rolePreflight + "; exit 0; fi\nif [ \"$1\" = --state-preflight ]; then exit 0; fi\necho " + tag + "\n")
		}
		return []byte("#!/bin/sh\nif [ \"$1\" = --state-preflight ]; then exit 0; fi\necho " + tag + "\n")
	}
	skillBytes := []byte(skillContent)
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gz)
	bins := map[string]releaseverify.FileDigest{}
	for _, bin := range releaseverify.AllReleaseBinaries {
		body := binScript(bin)
		sum := sha256.Sum256(body)
		bins[bin] = releaseverify.FileDigest{SHA256: hex.EncodeToString(sum[:]), Size: int64(len(body))}
		if err := tw.WriteHeader(&tar.Header{Name: "bin/" + bin, Typeflag: tar.TypeReg, Mode: 0o755, Size: int64(len(body))}); err != nil {
			t.Fatal(err)
		}
		if _, err := tw.Write(body); err != nil {
			t.Fatal(err)
		}
	}
	if err := tw.WriteHeader(&tar.Header{Name: releaseverify.SkillArchivePath, Typeflag: tar.TypeReg, Mode: 0o644, Size: int64(len(skillBytes))}); err != nil {
		t.Fatal(err)
	}
	if _, err := tw.Write(skillBytes); err != nil {
		t.Fatal(err)
	}
	if extraUnsafeEntry != nil {
		if err := tw.WriteHeader(extraUnsafeEntry); err != nil {
			t.Fatal(err)
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := gz.Close(); err != nil {
		t.Fatal(err)
	}
	archiveBytes := buf.Bytes()
	archiveSum := sha256.Sum256(archiveBytes)
	skillSum := sha256.Sum256(skillBytes)
	archiveName := releaseverify.ArchiveName(tag, goos, goarch)
	channel := "stable"
	if strings.Contains(tag, "-") {
		channel = "prerelease"
	}
	manifest := releaseverify.Manifest{
		SchemaVersion: releaseverify.ManifestSchemaVersion,
		Repo:          releaseverify.DefaultRepo,
		Tag:           tag,
		Version:       tag,
		Commit:        strings.Repeat("c", 40),
		Channel:       channel,
		PublishedAt:   "2026-12-14T12:00:00Z",
		GoVersion:     "1.27.4",
		KeyID:         rf.key.ID,
		TestOnly:      false,
		Skills: map[string]releaseverify.FileDigest{
			releaseverify.SkillArchivePath: {SHA256: hex.EncodeToString(skillSum[:]), Size: int64(len(skillBytes))},
		},
		Targets: map[string]releaseverify.TargetAsset{
			goos + "/" + goarch: {
				Archive:  archiveName,
				URL:      releaseverify.FixedTagAssetURL(rf.server.URL+"/download", tag, archiveName),
				SHA256:   hex.EncodeToString(archiveSum[:]),
				Size:     int64(len(archiveBytes)),
				Binaries: bins,
			},
		},
	}
	rawManifest, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	rawManifest = append(rawManifest, '\n')
	sig, err := releaseverify.SignSSHSig(rf.priv, rawManifest)
	if err != nil {
		t.Fatal(err)
	}
	manifestSum := sha256.Sum256(rawManifest)
	rf.assets["/download/"+tag+"/"+releaseverify.ManifestFilename] = rawManifest
	rf.assets["/download/"+tag+"/"+releaseverify.ManifestSignatureFilename] = sig
	rf.assets["/download/"+tag+"/"+archiveName] = archiveBytes
	return manifest, "sha256:" + hex.EncodeToString(manifestSum[:])
}

func TestReleaseUpgradePlainWithoutGoOrGitAndInterruptedCleanup(t *testing.T) {
	f := newUpgradeFixture(t)
	// Remove go and git completely from the host's recorded login PATH to prove
	// signed release upgrade needs neither toolchain.
	emptyTools := t.TempDir()
	paths, _ := resolveSetupPaths(f.home)
	plistPath := filepath.Join(paths.launchAgents, setupNodeAgentLabel+".plist")
	plistBytes, err := os.ReadFile(plistPath)
	if err != nil {
		t.Fatal(err)
	}
	f.loginPATH = emptyTools
	if err := os.WriteFile(plistPath, bytes.ReplaceAll(plistBytes, []byte(filepath.Dir(f.loginPATH)), []byte(emptyTools)), 0o644); err != nil {
		t.Fatal(err)
	}
	// Plant an interrupted stale staging folder to verify cleanup under lock.
	staleStage := filepath.Join(paths.data, ".upgrade-interrupted-prev")
	if err := os.MkdirAll(staleStage, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(staleStage, "partial.tar.gz"), []byte("partial"), 0o600); err != nil {
		t.Fatal(err)
	}

	rf := newReleaseFixtureServer(t)
	rf.latestTag = "v0.2.0"
	_, manifestDigest := rf.publishRelease(t, "v0.2.0", f.host.goos, runtime.GOARCH, "", "signed release skill v0.2.0\n", nil)

	f.commit = "v0.2.0"
	f.operations.fromSource = false
	f.operations.pin = ""
	f.operations.releaseClient = rf.clientFor(f.host.goos, runtime.GOARCH)
	f.operations.build = func(context.Context, string, string, string, string) error {
		t.Fatal("release upgrade must never invoke source build")
		return nil
	}

	report, err := runUpgrade(t.Context(), f.host, true, io.Discard)
	if err != nil {
		t.Fatalf("release upgrade failed: %v", err)
	}
	if report.Version != "v0.2.0" || report.AlreadyAt {
		t.Fatalf("unexpected report: %+v", report)
	}
	if _, err := os.Stat(staleStage); !os.IsNotExist(err) {
		t.Fatalf("interrupted stale stage was not cleaned up: %v", err)
	}
	receipt := readSetupReceipt(t, f.home)
	if receipt.InstalledVersion != "v0.2.0" || receipt.InstallSource != "release" || receipt.ManifestSHA256 != manifestDigest || receipt.SigningKeyID != rf.key.ID {
		t.Fatalf("unexpected release receipt: %+v", receipt)
	}
	if receipt.UpgradeSource {
		t.Fatal("release upgrade must not fabricate upgrade_source ownership")
	}
	for _, target := range paths.skillTargets {
		got, err := os.ReadFile(filepath.Join(f.home, target, "SKILL.md"))
		if err != nil || string(got) != "signed release skill v0.2.0\n" {
			t.Fatalf("skill %s not updated from signed release: %q %v", target, got, err)
		}
	}

	// Second run on same release short-circuits as AlreadyAt without restarts.
	f.launchd.commands = nil
	report2, err := runUpgrade(t.Context(), f.host, true, io.Discard)
	if err != nil || !report2.AlreadyAt || report2.Version != "v0.2.0" {
		t.Fatalf("expected AlreadyAt on repeat release upgrade: %+v %v", report2, err)
	}
	if len(f.launchd.mutating()) != 0 {
		t.Fatalf("AlreadyAt must not restart services: %v", f.launchd.mutating())
	}
}

func TestReleaseUpgradeFleetRoleIsolation(t *testing.T) {
	for _, role := range []serviceplan.Role{serviceplan.ControlPlane, serviceplan.Join} {
		t.Run(string(role), func(t *testing.T) {
			f := newFleetUpgradeFixture(t, role)
			rf := newReleaseFixtureServer(t)
			rf.publishRelease(t, "v0.3.0", f.host.goos, runtime.GOARCH, string(role), "fleet skill v0.3.0\n", nil)

			// For join role, remove pre-existing l1/l3 from fixture bin to prove join
			// release upgrade never installs or stages them.
			paths, _ := resolveSetupPaths(f.home)
			if role == serviceplan.Join {
				_ = os.Remove(filepath.Join(paths.bin, "wefty-l1"))
				_ = os.Remove(filepath.Join(paths.bin, "wefty-l3"))
			}

			f.commit = "v0.3.0"
			f.operations.fromSource = false
			f.operations.pin = ""
			f.operations.releaseVersion = "v0.3.0"
			f.operations.releaseClient = rf.clientFor(f.host.goos, runtime.GOARCH)
			f.operations.build = func(context.Context, string, string, string, string) error {
				t.Fatal("fleet release upgrade must not invoke source build")
				return nil
			}

			report, err := runUpgrade(t.Context(), f.host, true, io.Discard)
			if err != nil {
				t.Fatalf("fleet %s release upgrade failed: %v", role, err)
			}
			if report.Version != "v0.3.0" {
				t.Fatalf("version = %q, want v0.3.0", report.Version)
			}
			receipt := readSetupReceipt(t, f.home)
			if receipt.InstallSource != "release" || receipt.InstalledVersion != "v0.3.0" || receipt.SigningKeyID != rf.key.ID {
				t.Fatalf("unexpected fleet release receipt: %+v", receipt)
			}
			if role == serviceplan.Join {
				for _, forbidden := range []string{"wefty-l1", "wefty-l3"} {
					if _, err := os.Stat(filepath.Join(paths.bin, forbidden)); !os.IsNotExist(err) {
						t.Fatalf("join role must not install %s", forbidden)
					}
				}
			} else {
				for _, required := range releaseverify.AllReleaseBinaries {
					if _, err := os.Stat(filepath.Join(paths.bin, required)); err != nil {
						t.Fatalf("control-plane role missing %s: %v", required, err)
					}
				}
			}
		})
	}
}

func TestReleaseUpgradeFailuresNeverMutateOrFallbackToSource(t *testing.T) {
	cases := []struct {
		name      string
		setupCase func(t *testing.T, f *upgradeFixture, rf *releaseFixtureServer)
		wantErr   string
	}{
		{
			name: "bad_signature",
			setupCase: func(t *testing.T, f *upgradeFixture, rf *releaseFixtureServer) {
				rf.latestTag = "v0.2.0"
				rf.publishRelease(t, "v0.2.0", f.host.goos, runtime.GOARCH, "", "skill\n", nil)
				raw := rf.assets["/download/v0.2.0/"+releaseverify.ManifestFilename]
				tampered := bytes.Replace(raw, []byte("v0.2.0"), []byte("v0.2.9"), 1)
				rf.assets["/download/v0.2.0/"+releaseverify.ManifestFilename] = tampered
			},
			wantErr: "installed stack unchanged",
		},
		{
			name: "tampered_archive",
			setupCase: func(t *testing.T, f *upgradeFixture, rf *releaseFixtureServer) {
				rf.latestTag = "v0.2.0"
				rf.publishRelease(t, "v0.2.0", f.host.goos, runtime.GOARCH, "", "skill\n", nil)
				k := "/download/v0.2.0/" + releaseverify.ArchiveName("v0.2.0", f.host.goos, runtime.GOARCH)
				corrupt := append([]byte(nil), rf.assets[k]...)
				corrupt[len(corrupt)-1] ^= 0xff
				rf.assets[k] = corrupt
			},
			wantErr: "SHA-256 mismatch",
		},
		{
			name: "wrong_platform",
			setupCase: func(t *testing.T, f *upgradeFixture, rf *releaseFixtureServer) {
				rf.latestTag = "v0.2.0"
				otherOS := "linux"
				if f.host.goos == "linux" {
					otherOS = "darwin"
				}
				rf.publishRelease(t, "v0.2.0", otherOS, runtime.GOARCH, "", "skill\n", nil)
			},
			wantErr: "does not contain target",
		},
		{
			name: "unsafe_archive_symlink",
			setupCase: func(t *testing.T, f *upgradeFixture, rf *releaseFixtureServer) {
				rf.latestTag = "v0.2.0"
				rf.publishRelease(t, "v0.2.0", f.host.goos, runtime.GOARCH, "", "skill\n", &tar.Header{
					Name:     "bin/evil",
					Typeflag: tar.TypeSymlink,
					Linkname: "/etc/passwd",
				})
			},
			wantErr: "unsafe archive",
		},
		{
			name: "downgrade_refused_without_flag",
			setupCase: func(t *testing.T, f *upgradeFixture, rf *releaseFixtureServer) {
				// Record v0.3.0 as installed.
				paths, _ := resolveSetupPaths(f.home)
				receiptPath := filepath.Join(paths.config, setupManifestName)
				var m setupManifest
				b, _ := os.ReadFile(receiptPath)
				_ = json.Unmarshal(b, &m)
				m.InstalledVersion = "v0.3.0"
				b, _ = json.Marshal(m)
				_ = os.WriteFile(receiptPath, b, 0o600)

				rf.publishRelease(t, "v0.2.0", f.host.goos, runtime.GOARCH, "", "skill\n", nil)
				f.operations.releaseVersion = "v0.2.0"
				f.operations.allowDowngrade = false
			},
			wantErr: "refusing downgrade",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newUpgradeFixture(t)
			rf := newReleaseFixtureServer(t)
			f.operations.fromSource = false
			f.operations.pin = ""
			f.operations.releaseClient = rf.clientFor(f.host.goos, runtime.GOARCH)
			f.operations.build = func(context.Context, string, string, string, string) error {
				t.Fatal("failed release verification must NEVER fall back to source build")
				return nil
			}
			tc.setupCase(t, f, rf)

			before := installedUpgradeFiles(t, f)
			_, err := runUpgrade(t.Context(), f.host, true, io.Discard)
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("got err=%v, want substring %q", err, tc.wantErr)
			}
			after := installedUpgradeFiles(t, f)
			if !reflect.DeepEqual(before, after) {
				t.Fatalf("failed release upgrade mutated installed files")
			}
			if len(f.launchd.mutating()) != 0 {
				t.Fatalf("failed release upgrade touched services: %v", f.launchd.mutating())
			}
			assertNoUpgradeStage(t, f)
		})
	}
}

func TestUpgradeReleaseFlagsUsageAndMutualExclusion(t *testing.T) {
	badArgs := [][]string{
		{"--version=bad"},
		{"--version="},
		{"--allow-downgrade"},
		{"--release", "--allow-downgrade"},
		{"--release", "--version=v0.2.0"},
		{"--release", "--commit=" + strings.Repeat("a", 40)},
		{"--release", "--from-source"},
		{"--release", "--check"},
		{"--version=v0.2.0", "--commit=" + strings.Repeat("a", 40)},
		{"--version=v0.2.0", "--from-source"},
		{"--commit=" + strings.Repeat("a", 40), "--from-source"},
		{"--check", "--version=v0.2.0"},
		{"--check", "--from-source"},
		{"--allow-downgrade", "--from-source"},
	}
	for _, args := range badArgs {
		t.Run(strings.Join(args, "_"), func(t *testing.T) {
			err := executeUpgrade(t.Context(), globalOptions{}, args, io.Discard, io.Discard)
			if err == nil {
				t.Fatalf("expected usage error for %v", args)
			}
			if code := commandExitCode(err); code != exitUsage {
				t.Fatalf("exit code for %v = %d, want %d (%v)", args, code, exitUsage, err)
			}
		})
	}
	// Verify --help documents the new flags while keeping existing flags.
	var out bytes.Buffer
	if err := executeUpgrade(t.Context(), globalOptions{}, []string{"--help"}, &out, &out); err != nil {
		// flag.ErrHelp is returned as commandHelp via run(); parseCommandFlags returns *commandHelp.
		if !strings.Contains(err.Error(), "-version") && !strings.Contains(out.String(), "-version") {
			// Check usage text directly via run()
		}
	}
	out.Reset()
	if err := run(t.Context(), []string{"upgrade", "--help"}, &out, io.Discard); err != nil {
		t.Fatal(err)
	}
	for _, flagName := range []string{"-release", "-version", "-allow-downgrade", "-check", "-from-source", "-commit"} {
		if !strings.Contains(out.String(), flagName) {
			t.Errorf("upgrade --help missing %s:\n%s", flagName, out.String())
		}
	}
}

func TestInactiveRolloutBareUpgradeRetainsSourcePath(t *testing.T) {
	if releaseverify.SignedReleasesActive() {
		t.Fatal("Gate 1 must have inactive signed rollout (empty TrustedKeys)")
	}
	t.Run("plain", func(t *testing.T) {
		f := newUpgradeFixture(t)
		f.operations.fromSource = false
		f.operations.pin = ""
		f.operations.requestRelease = false
		f.operations.releaseVersion = ""
		f.operations.releaseClient = nil
		report, err := runUpgrade(t.Context(), f.host, true, io.Discard)
		if err != nil {
			t.Fatalf("bare plain upgrade failed in inactive rollout: %v", err)
		}
		if report.Version != f.commit || !slices.Contains(f.events, "build") {
			t.Fatalf("bare plain upgrade did not retain source path: version=%q events=%v", report.Version, f.events)
		}
	})
	t.Run("fleet_join", func(t *testing.T) {
		f := newFleetUpgradeFixture(t, serviceplan.Join)
		f.operations.fromSource = false
		f.operations.pin = ""
		f.operations.requestRelease = false
		f.operations.releaseVersion = ""
		f.operations.releaseClient = nil
		report, err := runUpgrade(t.Context(), f.host, true, io.Discard)
		if err != nil {
			t.Fatalf("bare fleet join upgrade failed in inactive rollout: %v", err)
		}
		if report.Version != f.commit || !slices.Contains(f.events, "build") {
			t.Fatalf("bare fleet join upgrade did not retain source path: version=%q events=%v", report.Version, f.events)
		}
	})
}

func TestInactiveRolloutExplicitReleaseFlagsFailClosedWithoutSourceFallback(t *testing.T) {
	if releaseverify.SignedReleasesActive() {
		t.Fatal("Gate 1 must have inactive signed rollout (empty TrustedKeys)")
	}
	for _, tc := range []struct {
		name           string
		requestRelease bool
		releaseVersion string
	}{
		{"explicit_release_flag", true, ""},
		{"explicit_version_flag", false, "v0.2.0"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newUpgradeFixture(t)
			f.operations.fromSource = false
			f.operations.pin = ""
			f.operations.requestRelease = tc.requestRelease
			f.operations.releaseVersion = tc.releaseVersion
			f.operations.releaseClient = nil
			f.operations.build = func(context.Context, string, string, string, string) error {
				t.Fatal("explicit signed-release failure must NEVER fall back to source build")
				return nil
			}
			before := installedUpgradeFiles(t, f)
			_, err := runUpgrade(t.Context(), f.host, true, io.Discard)
			if err == nil || !strings.Contains(err.Error(), releaseverify.ErrNoTrustedKeys.Error()) || !strings.Contains(err.Error(), upgradeStackUnchanged) {
				t.Fatalf("expected fail-closed ErrNoTrustedKeys + unchanged stack, got %v", err)
			}
			if !reflect.DeepEqual(before, installedUpgradeFiles(t, f)) || len(f.launchd.mutating()) != 0 {
				t.Fatalf("explicit signed-release failure mutated installation or services")
			}
			assertNoUpgradeStage(t, f)
		})
	}
}

func TestDecoupledRolloutWithEmbeddedKeysStillDefaultsToSource(t *testing.T) {
	rf := newReleaseFixtureServer(t)
	prevKeys := releaseverify.TrustedKeys
	prevDefault := releaseverify.DefaultToSignedReleases
	releaseverify.TrustedKeys = []releaseverify.TrustedKey{rf.key}
	releaseverify.DefaultToSignedReleases = false
	t.Cleanup(func() {
		releaseverify.TrustedKeys = prevKeys
		releaseverify.DefaultToSignedReleases = prevDefault
	})
	if releaseverify.SignedReleasesActive() {
		t.Fatal("SignedReleasesActive must stay false when DefaultToSignedReleases is false even with TrustedKeys populated")
	}

	// Bare upgrade (including --yes) still takes the source path upfront.
	f := newUpgradeFixture(t)
	f.operations.fromSource = false
	f.operations.pin = ""
	f.operations.requestRelease = false
	f.operations.releaseVersion = ""
	f.operations.releaseClient = nil
	report, err := runUpgrade(t.Context(), f.host, true, io.Discard)
	if err != nil {
		t.Fatalf("bare upgrade with keys embedded but rollout inactive failed: %v", err)
	}
	if report.Version != f.commit || !slices.Contains(f.events, "build") {
		t.Fatalf("expected source path while rollout inactive: version=%q events=%v", report.Version, f.events)
	}

	// Explicit --release enters signed mode and fails closed without falling back to source.
	f2 := newUpgradeFixture(t)
	f2.operations.fromSource = false
	f2.operations.pin = ""
	f2.operations.requestRelease = true
	f2.operations.releaseClient = &releaseverify.Client{
		Repo:              releaseverify.DefaultRepo,
		APIBaseURL:        rf.server.URL,
		DownloadBaseURL:   rf.server.URL + "/download",
		Keys:              []releaseverify.TrustedKey{rf.key},
		GOOS:              f2.host.goos,
		GOARCH:            runtime.GOARCH,
		AllowLoopbackHTTP: true,
	}
	f2.operations.build = func(context.Context, string, string, string, string) error {
		t.Fatal("explicit --release failure must never fall back to source")
		return nil
	}
	// rf.latestTag is empty (404): signed mode must fail closed.
	if _, err := runUpgrade(t.Context(), f2.host, true, io.Discard); err == nil {
		t.Fatal("expected explicit --release to fail closed when no release exists")
	}
}

func TestFleetReleaseVerificationFailureDoesNotMutateConversionRecord(t *testing.T) {
	f := newFleetUpgradeFixture(t, serviceplan.Join)
	paths, _ := resolveSetupPaths(f.home)

	// Plant a completed plain conversion record like TestFleetUpgradeRetiresOldCompletedConversion.
	plain := newConversionFixture(t)
	request := plain.request(t)
	request.afterFleetStep = func(step string) error {
		if step == "committed" {
			return context.Canceled
		}
		return nil
	}
	_, _ = runSetup(t.Context(), plain.host, request)
	oldPaths, _ := resolveSetupPaths(plain.home)
	record, err := readPlainConversion(oldPaths)
	if err != nil || record == nil {
		t.Fatalf("read conversion record: %v", err)
	}
	record.NodeID = f.profile(t).Identities.Node
	record.Profile.Identities.Node = record.NodeID
	record.History.Directory = filepath.Join(paths.data, plainHistoryFolder, record.NodeID)
	stage, _ := readFleetSetupRecord(paths)
	record.JoinCode = stage.JoinCode
	if err := os.MkdirAll(record.History.Directory, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(record.History.Directory, 0o500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(record.History.Directory, 0o700) })

	receiptPath := filepath.Join(paths.config, setupManifestName)
	payload, _ := os.ReadFile(receiptPath)
	var receipt setupManifest
	_ = json.Unmarshal(payload, &receipt)
	receipt.History = &record.History
	payload, _ = json.Marshal(receipt)
	if err := os.WriteFile(receiptPath, payload, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := savePlainConversion(paths, record); err != nil {
		t.Fatal(err)
	}
	convPath := filepath.Join(paths.config, plainConversionName)
	beforeConv, err := os.ReadFile(convPath)
	if err != nil {
		t.Fatal(err)
	}

	// Attempt explicit signed release upgrade with empty TrustedKeys (fails closed).
	f.operations.requestRelease = true
	f.operations.releaseClient = nil
	if _, err := runUpgrade(t.Context(), f.host, true, io.Discard); err == nil {
		t.Fatal("expected signed release failure")
	}

	// Conversion record must NOT have been retired or mutated!
	afterConv, err := os.ReadFile(convPath)
	if err != nil {
		t.Fatalf("conversion record was mutated or removed on verification failure: %v", err)
	}
	if !bytes.Equal(beforeConv, afterConv) {
		t.Fatal("conversion record bytes changed on verification failure")
	}
	if _, err := os.Stat(filepath.Join(record.History.Directory, "conversion-record.json")); !os.IsNotExist(err) {
		t.Fatalf("history directory was unexpectedly mutated on verification failure: %v", err)
	}
}

func TestRefusedRollbackPreservesAntiDowngradeFloor(t *testing.T) {
	f := newUpgradeFixture(t)
	paths, _ := resolveSetupPaths(f.home)
	receiptPath := filepath.Join(paths.config, setupManifestName)
	var m setupManifest
	b, _ := os.ReadFile(receiptPath)
	_ = json.Unmarshal(b, &m)
	m.InstalledVersion = "v0.2.0"
	b, _ = json.Marshal(m)
	if err := os.WriteFile(receiptPath, b, 0o600); err != nil {
		t.Fatal(err)
	}

	// Simulate refused rollback when activating v0.3.0 (new binaries retained, InstalledVersion cleared).
	if err := refreshPartialUpgradeReceipt(paths, map[string]string{}, false, "v0.3.0"); err != nil {
		t.Fatal(err)
	}
	receipt := readSetupReceipt(t, f.home)
	if receipt.InstalledVersion != "" {
		t.Fatalf("refused rollback receipt must not claim completed InstalledVersion, got %q", receipt.InstalledVersion)
	}
	if receipt.AntiDowngradeFloor != "v0.3.0" {
		t.Fatalf("refused rollback AntiDowngradeFloor = %q, want v0.3.0", receipt.AntiDowngradeFloor)
	}

	// Attempting to install v0.2.0 without --allow-downgrade must still be refused!
	rf := newReleaseFixtureServer(t)
	rf.publishRelease(t, "v0.2.0", f.host.goos, runtime.GOARCH, "", "skill\n", nil)
	f.operations.releaseVersion = "v0.2.0"
	f.operations.allowDowngrade = false
	f.operations.releaseClient = rf.clientFor(f.host.goos, runtime.GOARCH)
	_, err := runUpgrade(t.Context(), f.host, true, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "refusing downgrade from installed v0.3.0 to v0.2.0") {
		t.Fatalf("expected anti-downgrade refusal against preserved floor v0.3.0, got %v", err)
	}
}

func TestUpgradeReleaseDoesNotDownloadArchiveDuringCheck(t *testing.T) {
	f := newUpgradeFixture(t)
	rf := newReleaseFixtureServer(t)
	rf.latestTag = "v0.2.0"
	rf.publishRelease(t, "v0.2.0", f.host.goos, runtime.GOARCH, "", "skill\n", nil)

	f.host.upgrade = &upgradeHost{releaseClient: rf.clientFor(f.host.goos, runtime.GOARCH)}
	var out bytes.Buffer
	if err := executeUpgradeCheck(t.Context(), f.host, globalOptions{jsonOutput: true}, &out); err != nil {
		t.Fatalf("upgrade --check failed: %v", err)
	}
	for _, req := range rf.requests {
		if strings.HasSuffix(req, ".tar.gz") {
			t.Fatalf("--check must never download binary archives: %v", rf.requests)
		}
	}
	if !slices.Contains(rf.requests, "/download/v0.2.0/"+releaseverify.ManifestFilename) ||
		!slices.Contains(rf.requests, "/download/v0.2.0/"+releaseverify.ManifestSignatureFilename) {
		t.Fatalf("--check did not verify signed manifest: %v", rf.requests)
	}
}
