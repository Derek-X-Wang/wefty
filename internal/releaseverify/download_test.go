package releaseverify

import (
	"archive/tar"
	"context"
	"crypto/ed25519"
	"crypto/tls"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

type signedReleaseFixture struct {
	server        *httptest.Server
	priv          ed25519.PrivateKey
	key           TrustedKey
	assets        map[string][]byte
	latestPayload []byte
	archiveHits   atomic.Int64
	latestHits    atomic.Int64
	mu            sync.RWMutex
	redirectMap   map[string]string
}

func newSignedReleaseFixture(t *testing.T, tag, goos, goarch string, items []tarItem, mutateManifest func(*Manifest)) *signedReleaseFixture {
	t.Helper()
	priv, key := generateTestKeypair(t, "wefty-test-2026", KeyActive, KeyRoleRelease)
	fx := &signedReleaseFixture{
		priv:        priv,
		key:         key,
		assets:      map[string][]byte{},
		redirectMap: map[string]string{},
	}
	fx.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fx.mu.RLock()
		if dest, ok := fx.redirectMap[r.URL.Path]; ok {
			fx.mu.RUnlock()
			http.Redirect(w, r, dest, http.StatusFound)
			return
		}
		if r.URL.Path == "/repos/"+DefaultRepo+"/releases/latest" {
			payload := fx.latestPayload
			fx.mu.RUnlock()
			fx.latestHits.Add(1)
			if len(payload) == 0 {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write(payload)
			return
		}
		body, ok := fx.assets[r.URL.Path]
		fx.mu.RUnlock()
		if strings.HasSuffix(r.URL.Path, ".tar.gz") {
			fx.archiveHits.Add(1)
		}
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(body)
	}))
	t.Cleanup(fx.server.Close)

	if items == nil {
		items = standardArchiveItems(goos, goarch)
	}
	rawTar := buildRawTarBytes(t, items)
	archGz := gzipRawTar(t, rawTar)
	archName := ArchiveName(tag, goos, goarch)
	execBytes := fakeExecutableFor(goos, goarch)
	execDig := FileDigest{SHA256: sha256Hex(execBytes), Size: int64(len(execBytes))}
	skillBytes := []byte("# wefty skill\n")
	skillDig := FileDigest{SHA256: sha256Hex(skillBytes), Size: int64(len(skillBytes))}

	channel := "stable"
	if strings.Contains(tag, "-") {
		channel = "prerelease"
	}
	m := Manifest{
		SchemaVersion: ManifestSchemaVersion,
		Repo:          DefaultRepo,
		Tag:           tag,
		Version:       tag,
		Commit:        strings.Repeat("a", 40),
		Channel:       channel,
		PublishedAt:   "2026-12-14T00:00:00Z",
		GoVersion:     "1.27.4",
		KeyID:         key.ID,
		TestOnly:      false,
		Skills:        map[string]FileDigest{SkillArchivePath: skillDig},
		Targets: map[string]TargetAsset{
			goos + "/" + goarch: {
				Archive: archName,
				URL:     FixedTagAssetURL(fx.server.URL+"/download", tag, archName),
				SHA256:  sha256Hex(archGz),
				Size:    int64(len(archGz)),
				Binaries: map[string]FileDigest{
					"wefty":       execDig,
					"wefty-l1":    execDig,
					"wefty-l3":    execDig,
					"wefty-agent": execDig,
				},
			},
		},
	}
	if mutateManifest != nil {
		mutateManifest(&m)
	}
	rawM, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	rawM = append(rawM, '\n')
	sig, err := SignSSHSig(priv, rawM)
	if err != nil {
		t.Fatal(err)
	}

	fx.assets["/download/"+tag+"/"+ManifestFilename] = rawM
	fx.assets["/download/"+tag+"/"+ManifestSignatureFilename] = sig
	fx.assets["/download/"+tag+"/"+archName] = archGz
	latestJSON, _ := json.Marshal(githubLatestRelease{TagName: tag, Draft: false, Prerelease: channel != "stable"})
	fx.latestPayload = latestJSON
	return fx
}

func (fx *signedReleaseFixture) client(goos, goarch string) *Client {
	return &Client{
		Repo:              DefaultRepo,
		APIBaseURL:        fx.server.URL,
		DownloadBaseURL:   fx.server.URL + "/download",
		Keys:              []TrustedKey{fx.key},
		GOOS:              goos,
		GOARCH:            goarch,
		allowLoopbackHTTP: true,
	}
}

func TestDefaultClientAndRolloutGuardFailClosed(t *testing.T) {
	if len(TrustedKeys) != 0 {
		t.Fatalf("production TrustedKeys must stay empty in Gate 1, got %d keys", len(TrustedKeys))
	}
	if DefaultToSignedReleases {
		t.Fatal("DefaultToSignedReleases must stay false in Gate 1")
	}
	if SignedReleasesActive() {
		t.Fatal("SignedReleasesActive() must be false in Gate 1")
	}

	c := DefaultClient()
	_, err := c.DownloadAndStage(t.Context(), StageRequest{
		Tag:      "v0.2.0",
		Role:     "control-plane",
		StageDir: filepath.Join(t.TempDir(), "stage"),
	})
	if !errors.Is(err, ErrNoTrustedKeys) {
		t.Fatalf("want ErrNoTrustedKeys from DefaultClient, got %v", err)
	}

	chk := c.CheckForUpdate(t.Context(), UpdateCheckRequest{CurrentVersion: "v0.1.0"})
	if chk.State != UpdateStateUnverified {
		t.Fatalf("want UpdateStateUnverified with empty production keys, got %+v", chk)
	}
}

func TestValidateURLProductionAllowlistAndRedirects(t *testing.T) {
	c := DefaultClient()
	for _, good := range []struct {
		u   string
		api bool
	}{
		{"https://api.github.com/repos/Derek-X-Wang/wefty/releases/latest", true},
		{"https://github.com/Derek-X-Wang/wefty/releases/download/v0.2.0/wefty-release-manifest.json", false},
		{"https://objects.githubusercontent.com/github-production-release-asset/123", false},
		{"https://release-assets.githubusercontent.com/github-production-release-asset/123", false},
	} {
		if err := c.ValidateURL(good.u, good.api); err != nil {
			t.Errorf("expected allowed URL %s (api=%v): %v", good.u, good.api, err)
		}
	}
	for _, bad := range []struct {
		u   string
		api bool
	}{
		{"http://github.com/Derek-X-Wang/wefty/releases/download/v0.2.0/a", false},
		{"https://evil.example/a", false},
		{"https://github.com/a", true},
		{"https://api.github.com/a", false},
		{"http://127.0.0.1:8080/a", false},
		{"https://user:pass@github.com/a", false},
		{"file:///etc/passwd", false},
	} {
		if err := c.ValidateURL(bad.u, bad.api); !errors.Is(err, ErrURLNotAllowed) {
			t.Errorf("expected ErrURLNotAllowed for %s (api=%v), got %v", bad.u, bad.api, err)
		}
	}

	// Redirect to untrusted host must be blocked with ErrRedirectBlocked.
	fx := newSignedReleaseFixture(t, "v0.2.0", "linux", "amd64", nil, nil)
	fx.mu.Lock()
	fx.redirectMap["/download/v0.2.0/"+ArchiveName("v0.2.0", "linux", "amd64")] = "https://evil.example/release.tar.gz"
	fx.mu.Unlock()
	parent := t.TempDir()
	stageDir := filepath.Join(parent, "stage")
	_, err := fx.client("linux", "amd64").DownloadAndStage(t.Context(), StageRequest{
		Tag: "v0.2.0", Role: "control-plane", StageDir: stageDir,
	})
	if !errors.Is(err, ErrRedirectBlocked) {
		t.Fatalf("want ErrRedirectBlocked on untrusted redirect, got %v", err)
	}
	if entries, _ := os.ReadDir(parent); len(entries) != 0 {
		t.Fatalf("redirect failure left staging residue: %d entries", len(entries))
	}

	// Too many redirects (>5) must be blocked with ErrRedirectBlocked.
	fx2 := newSignedReleaseFixture(t, "v0.2.0", "linux", "amd64", nil, nil)
	fx2.mu.Lock()
	archPath := "/download/v0.2.0/" + ArchiveName("v0.2.0", "linux", "amd64")
	fx2.redirectMap[archPath] = fx2.server.URL + "/r1"
	fx2.redirectMap["/r1"] = fx2.server.URL + "/r2"
	fx2.redirectMap["/r2"] = fx2.server.URL + "/r3"
	fx2.redirectMap["/r3"] = fx2.server.URL + "/r4"
	fx2.redirectMap["/r4"] = fx2.server.URL + "/r5"
	fx2.redirectMap["/r5"] = fx2.server.URL + "/r6"
	fx2.mu.Unlock()
	_, err = fx2.client("linux", "amd64").DownloadAndStage(t.Context(), StageRequest{
		Tag: "v0.2.0", Role: "control-plane", StageDir: filepath.Join(t.TempDir(), "stage"),
	})
	if !errors.Is(err, ErrRedirectBlocked) {
		t.Fatalf("want ErrRedirectBlocked on redirect loop, got %v", err)
	}
}

func TestDownloadAndStageHappyRoleIsolationAndFixedTagDiscovery(t *testing.T) {
	fx := newSignedReleaseFixture(t, "v0.2.0", "linux", "amd64", nil, nil)

	for _, tc := range []struct {
		role        string
		wantBins    []string
		absentBins  []string
		explicitTag string
	}{
		{role: "control-plane", wantBins: AllReleaseBinaries, explicitTag: "v0.2.0"},
		{role: "legacy-plain", wantBins: AllReleaseBinaries, explicitTag: ""}, // resolves latest stable tag -> fixed tag URL
		{role: "join", wantBins: []string{"wefty", "wefty-agent"}, absentBins: []string{"wefty-l1", "wefty-l3"}, explicitTag: "v0.2.0"},
	} {
		t.Run(tc.role, func(t *testing.T) {
			parent := t.TempDir()
			stageDir := filepath.Join(parent, "staged")
			res, err := fx.client("linux", "amd64").DownloadAndStage(t.Context(), StageRequest{
				Tag:      tc.explicitTag,
				Role:     tc.role,
				StageDir: stageDir,
			})
			if err != nil {
				t.Fatalf("DownloadAndStage(%s) failed: %v", tc.role, err)
			}
			if res.Verified.Manifest.Tag != "v0.2.0" || res.Role != tc.role {
				t.Fatalf("unexpected staged metadata: %+v", res)
			}
			entries, err := os.ReadDir(res.BinariesDir)
			if err != nil {
				t.Fatal(err)
			}
			if len(entries) != len(tc.wantBins) {
				t.Fatalf("role %s staged %d binaries, want %d", tc.role, len(entries), len(tc.wantBins))
			}
			for _, bin := range tc.wantBins {
				if _, err := os.Stat(filepath.Join(res.BinariesDir, bin)); err != nil {
					t.Errorf("role %s missing binary %s: %v", tc.role, bin, err)
				}
				if res.BinaryDigests[bin] == "" {
					t.Errorf("role %s missing recorded digest for %s", tc.role, bin)
				}
			}
			for _, absent := range tc.absentBins {
				if _, err := os.Lstat(filepath.Join(res.BinariesDir, absent)); !os.IsNotExist(err) {
					t.Errorf("role %s must not stage %s", tc.role, absent)
				}
			}
			if _, err := os.Stat(filepath.Join(res.SkillsDir, "wefty", "SKILL.md")); err != nil {
				t.Errorf("missing staged skill: %v", err)
			}
			// Parent directory must contain only the atomically published stageDir (zero leftover .wefty-stage-*).
			parentEntries, _ := os.ReadDir(parent)
			if len(parentEntries) != 1 || parentEntries[0].Name() != "staged" {
				t.Fatalf("unexpected parent entries after atomic stage: %d", len(parentEntries))
			}
		})
	}
}

func TestDownloadAndStageNegativeControlsAndStatePreservation(t *testing.T) {
	t.Run("existing_stage_dir_refused_with_existing_files_untouched", func(t *testing.T) {
		fx := newSignedReleaseFixture(t, "v0.2.0", "linux", "amd64", nil, nil)
		existing := t.TempDir()
		sentinel := filepath.Join(existing, "keep.txt")
		if err := os.WriteFile(sentinel, []byte("original-state\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		_, err := fx.client("linux", "amd64").DownloadAndStage(t.Context(), StageRequest{
			Tag: "v0.2.0", Role: "control-plane", StageDir: existing,
		})
		if !errors.Is(err, ErrStageExists) {
			t.Fatalf("want ErrStageExists, got %v", err)
		}
		got, err := os.ReadFile(sentinel)
		if err != nil || string(got) != "original-state\n" {
			t.Fatalf("existing state was altered: %q %v", got, err)
		}
		if fx.archiveHits.Load() != 0 {
			t.Fatal("must refuse occupied StageDir before downloading archive")
		}
	})

	t.Run("tampered_archive_rejected_before_extraction", func(t *testing.T) {
		fx := newSignedReleaseFixture(t, "v0.2.0", "linux", "amd64", nil, nil)
		archKey := "/download/v0.2.0/" + ArchiveName("v0.2.0", "linux", "amd64")
		corrupt := append([]byte(nil), fx.assets[archKey]...)
		corrupt[0] ^= 0xff
		fx.assets[archKey] = corrupt

		parent := t.TempDir()
		stageDir := filepath.Join(parent, "stage")
		_, err := fx.client("linux", "amd64").DownloadAndStage(t.Context(), StageRequest{
			Tag: "v0.2.0", Role: "control-plane", StageDir: stageDir,
		})
		if !errors.Is(err, ErrDigestMismatch) {
			t.Fatalf("want ErrDigestMismatch, got %v", err)
		}
		if entries, _ := os.ReadDir(parent); len(entries) != 0 {
			t.Fatalf("failed verification left files in parent: %d", len(entries))
		}
	})

	t.Run("oversized_archive_response_rejected_independent_of_headers", func(t *testing.T) {
		fx := newSignedReleaseFixture(t, "v0.2.0", "linux", "amd64", nil, nil)
		archKey := "/download/v0.2.0/" + ArchiveName("v0.2.0", "linux", "amd64")
		fx.assets[archKey] = append(append([]byte(nil), fx.assets[archKey]...), 0x00) // +1 byte past signed target.Size

		_, err := fx.client("linux", "amd64").DownloadAndStage(t.Context(), StageRequest{
			Tag: "v0.2.0", Role: "control-plane", StageDir: filepath.Join(t.TempDir(), "stage"),
		})
		if !errors.Is(err, ErrCompressedLimitExceeded) {
			t.Fatalf("want ErrCompressedLimitExceeded on +1 byte response, got %v", err)
		}
	})

	t.Run("downgrade_refused_by_current_version_and_floor_unless_explicit", func(t *testing.T) {
		fx := newSignedReleaseFixture(t, "v0.2.0", "linux", "amd64", nil, nil)
		c := fx.client("linux", "amd64")

		// Installed newer version refused.
		_, err := c.DownloadAndStage(t.Context(), StageRequest{
			Tag: "v0.2.0", CurrentVersion: "v0.3.0", Role: "control-plane",
			StageDir: filepath.Join(t.TempDir(), "s1"),
		})
		if !errors.Is(err, ErrDowngradeRefused) {
			t.Fatalf("want ErrDowngradeRefused for CurrentVersion=v0.3.0, got %v", err)
		}

		// Anti-downgrade floor refused even when CurrentVersion is empty (post-refused-rollback state).
		_, err = c.DownloadAndStage(t.Context(), StageRequest{
			Tag: "v0.2.0", AntiDowngradeFloor: "v0.3.0", Role: "control-plane",
			StageDir: filepath.Join(t.TempDir(), "s2"),
		})
		if !errors.Is(err, ErrDowngradeRefused) {
			t.Fatalf("want ErrDowngradeRefused for AntiDowngradeFloor=v0.3.0, got %v", err)
		}

		// Explicit AllowDowngrade succeeds.
		if _, err := c.DownloadAndStage(t.Context(), StageRequest{
			Tag: "v0.2.0", CurrentVersion: "v0.3.0", AntiDowngradeFloor: "v0.3.0", AllowDowngrade: true,
			Role: "control-plane", StageDir: filepath.Join(t.TempDir(), "s3"),
		}); err != nil {
			t.Fatalf("expected explicit AllowDowngrade to succeed, got %v", err)
		}
	})

	t.Run("windows_and_wrong_arch_and_test_only_rejected", func(t *testing.T) {
		fx := newSignedReleaseFixture(t, "v0.2.0", "linux", "amd64", nil, nil)
		_, err := fx.client("windows", "amd64").DownloadAndStage(t.Context(), StageRequest{
			Tag: "v0.2.0", Role: "control-plane", StageDir: filepath.Join(t.TempDir(), "w"),
		})
		if !errors.Is(err, ErrUnsupportedPlatform) {
			t.Fatalf("want ErrUnsupportedPlatform for Windows, got %v", err)
		}

		// Mislabeled binary header (Mach-O inside linux/amd64 tarball signed by test key).
		badItems := []tarItem{
			{name: "bin/wefty", body: minimalMachO("arm64")},
			{name: "bin/wefty-l1", body: minimalELF("amd64")},
			{name: "bin/wefty-l3", body: minimalELF("amd64")},
			{name: "bin/wefty-agent", body: minimalELF("amd64")},
			{name: SkillArchivePath, body: []byte("# wefty skill\n")},
		}
		fxBadArch := newSignedReleaseFixture(t, "v0.2.0", "linux", "amd64", badItems, func(m *Manifest) {
			t := m.Targets["linux/amd64"]
			macho := minimalMachO("arm64")
			t.Binaries["wefty"] = FileDigest{SHA256: sha256Hex(macho), Size: int64(len(macho))}
			m.Targets["linux/amd64"] = t
		})
		_, err = fxBadArch.client("linux", "amd64").DownloadAndStage(t.Context(), StageRequest{
			Tag: "v0.2.0", Role: "control-plane", StageDir: filepath.Join(t.TempDir(), "badarch"),
		})
		if !errors.Is(err, ErrInvalidExecutableHeader) {
			t.Fatalf("want ErrInvalidExecutableHeader, got %v", err)
		}

		// test_only rejected when AllowTestOnly is false.
		fxTestOnly := newSignedReleaseFixture(t, "v0.2.0", "linux", "amd64", nil, func(m *Manifest) {
			m.TestOnly = true
		})
		_, err = fxTestOnly.client("linux", "amd64").DownloadAndStage(t.Context(), StageRequest{
			Tag: "v0.2.0", Role: "control-plane", StageDir: filepath.Join(t.TempDir(), "to"),
		})
		if !errors.Is(err, ErrManifestInvalid) {
			t.Fatalf("want ErrManifestInvalid on test_only manifest, got %v", err)
		}
	})

	t.Run("unsafe_archive_entries_rejected_during_confined_extraction", func(t *testing.T) {
		for _, tc := range []struct {
			name    string
			items   []tarItem
			wantErr error
		}{
			{"symlink", append(standardArchiveItems("linux", "amd64"), tarItem{name: "bin/evil", typeflag: tar.TypeSymlink, linkname: "/etc/passwd"}), ErrUnsafeArchiveEntryType},
			{"traversal", append(standardArchiveItems("linux", "amd64"), tarItem{name: "../evil", body: []byte("x")}), ErrUnsafeArchivePath},
			{"duplicate", append(standardArchiveItems("linux", "amd64"), tarItem{name: "bin/wefty", body: minimalELF("amd64")}), ErrDuplicateArchiveEntry},
			{"unexpected_file", append(standardArchiveItems("linux", "amd64"), tarItem{name: "bin/extra", body: []byte("x")}), ErrUnexpectedArchiveEntry},
		} {
			t.Run(tc.name, func(t *testing.T) {
				fx := newSignedReleaseFixture(t, "v0.2.0", "linux", "amd64", tc.items, nil)
				parent := t.TempDir()
				_, err := fx.client("linux", "amd64").DownloadAndStage(t.Context(), StageRequest{
					Tag: "v0.2.0", Role: "control-plane", StageDir: filepath.Join(parent, "s"),
				})
				if !errors.Is(err, tc.wantErr) {
					t.Fatalf("want %v, got %v", tc.wantErr, err)
				}
				if entries, _ := os.ReadDir(parent); len(entries) != 0 {
					t.Fatalf("unsafe archive left files in parent: %d", len(entries))
				}
			})
		}
	})

	t.Run("darwin_apple_notarized_codesign_and_team_id_enforced", func(t *testing.T) {
		fx := newSignedReleaseFixture(t, "v0.2.0", "darwin", "arm64", nil, func(m *Manifest) {
			t := m.Targets["darwin/arm64"]
			t.AppleNotarized = true
			t.AppleTeamID = "TEAM123456"
			m.Targets["darwin/arm64"] = t
		})

		cWrong := fx.client("darwin", "arm64")
		cWrong.codesignRunner = func(_ context.Context, _ string, args ...string) ([]byte, error) {
			if args[0] == "--verify" {
				return nil, nil
			}
			return []byte("Authority=Developer ID\nTeamIdentifier=WRONG99999\n"), nil
		}
		if _, err := cWrong.DownloadAndStage(t.Context(), StageRequest{
			Tag: "v0.2.0", Role: "join", StageDir: filepath.Join(t.TempDir(), "badteam"),
		}); !errors.Is(err, ErrCodesignInvalid) {
			t.Fatalf("want ErrCodesignInvalid for wrong TeamIdentifier, got %v", err)
		}

		cGood := fx.client("darwin", "arm64")
		cGood.codesignRunner = func(_ context.Context, _ string, args ...string) ([]byte, error) {
			if args[0] == "--verify" {
				return nil, nil
			}
			return []byte("Authority=Developer ID\nTeamIdentifier=TEAM123456\n"), nil
		}
		if _, err := cGood.DownloadAndStage(t.Context(), StageRequest{
			Tag: "v0.2.0", Role: "join", StageDir: filepath.Join(t.TempDir(), "goodteam"),
		}); err != nil {
			t.Fatalf("expected matching TeamIdentifier to pass: %v", err)
		}
	})

	t.Run("latest_discovery_rejects_draft_and_prerelease", func(t *testing.T) {
		fx := newSignedReleaseFixture(t, "v0.2.0", "linux", "amd64", nil, nil)
		fx.latestPayload, _ = json.Marshal(githubLatestRelease{TagName: "v0.2.0", Draft: true})
		if _, err := fx.client("linux", "amd64").ResolveLatestStableTag(t.Context()); !errors.Is(err, ErrManifestInvalid) {
			t.Fatalf("want ErrManifestInvalid on draft latest, got %v", err)
		}
		fx.latestPayload, _ = json.Marshal(githubLatestRelease{TagName: "v0.2.0-rc.1", Prerelease: true})
		if _, err := fx.client("linux", "amd64").ResolveLatestStableTag(t.Context()); !errors.Is(err, ErrManifestInvalid) {
			t.Fatalf("want ErrManifestInvalid on prerelease latest, got %v", err)
		}
	})
}

func TestCheckForUpdateAdvisoryStatesAndNoTarballDownloads(t *testing.T) {
	fx := newSignedReleaseFixture(t, "v0.2.0", "linux", "amd64", nil, nil)
	c := fx.client("linux", "amd64")

	// Disabled makes zero network calls.
	dis := c.CheckForUpdate(t.Context(), UpdateCheckRequest{CurrentVersion: "v0.1.0", Disabled: true})
	if dis.State != UpdateStateDisabled || fx.latestHits.Load() != 0 {
		t.Fatalf("expected disabled with zero network hits, got %+v hits=%d", dis, fx.latestHits.Load())
	}

	// Update available.
	avail := c.CheckForUpdate(t.Context(), UpdateCheckRequest{CurrentVersion: "v0.1.0"})
	if avail.State != UpdateStateUpdateAvailable || avail.LatestVersion != "v0.2.0" {
		t.Fatalf("expected update_available, got %+v", avail)
	}

	// Up to date.
	cur := c.CheckForUpdate(t.Context(), UpdateCheckRequest{CurrentVersion: "v0.2.0"})
	if cur.State != UpdateStateUpToDate {
		t.Fatalf("expected up_to_date, got %+v", cur)
	}

	// Ahead of latest (installed SemVer newer than latest stable — distinct from up_to_date).
	ahead := c.CheckForUpdate(t.Context(), UpdateCheckRequest{CurrentVersion: "v0.3.0"})
	if ahead.State != UpdateStateAheadOfLatest || ahead.LatestVersion != "v0.2.0" {
		t.Fatalf("expected ahead_of_latest, got %+v", ahead)
	}

	// Non-release build (dev or git SHA).
	dev := c.CheckForUpdate(t.Context(), UpdateCheckRequest{CurrentVersion: "dev"})
	if dev.State != UpdateStateNonReleaseBuild || dev.LatestVersion != "v0.2.0" {
		t.Fatalf("expected non_release_build, got %+v", dev)
	}

	// Bad signature -> unverified (never up_to_date).
	fx.assets["/download/v0.2.0/"+ManifestSignatureFilename] = []byte("invalid-sig")
	badSig := c.CheckForUpdate(t.Context(), UpdateCheckRequest{CurrentVersion: "v0.2.0"})
	if badSig.State != UpdateStateUnverified || badSig.Reason == "" {
		t.Fatalf("expected unverified on bad signature, got %+v", badSig)
	}

	// Offline / unreachable server -> unverified (never up_to_date).
	cOffline := fx.client("linux", "amd64")
	cOffline.APIBaseURL = "http://127.0.0.1:1"
	cOffline.HTTPTimeout = 500 * time.Millisecond
	off := cOffline.CheckForUpdate(t.Context(), UpdateCheckRequest{CurrentVersion: "v0.2.0"})
	if off.State != UpdateStateUnverified || off.Reason == "" {
		t.Fatalf("expected unverified when offline, got %+v", off)
	}

	// Advisory checks must NEVER download binary tarballs.
	if fx.archiveHits.Load() != 0 {
		t.Fatalf("advisory update checks downloaded %d tarballs, want 0", fx.archiveHits.Load())
	}
}

func TestDownloadAndStageEdgeControlsAndConcurrency(t *testing.T) {
	t.Run("corrupted_floor_fails_closed_while_dev_current_version_allowed", func(t *testing.T) {
		fx := newSignedReleaseFixture(t, "v0.2.0", "linux", "amd64", nil, nil)
		c := fx.client("linux", "amd64")

		// Corrupted persisted anti-downgrade floor must fail closed.
		badStage := filepath.Join(t.TempDir(), "bad-floor")
		_, err := c.DownloadAndStage(t.Context(), StageRequest{
			Tag:                "v0.2.0",
			AntiDowngradeFloor: "not-a-semver",
			Role:               "join",
			StageDir:           badStage,
		})
		if !errors.Is(err, ErrManifestInvalid) {
			t.Fatalf("expected ErrManifestInvalid on corrupted floor, got %v", err)
		}
		if _, statErr := os.Lstat(badStage); !os.IsNotExist(statErr) {
			t.Fatalf("stage dir must not exist on failure, stat err=%v", statErr)
		}

		// Dev CurrentVersion is allowed to install a valid signed release.
		devStage := filepath.Join(t.TempDir(), "dev-upgrade")
		if _, err := c.DownloadAndStage(t.Context(), StageRequest{
			Tag:            "v0.2.0",
			CurrentVersion: "dev",
			Role:           "join",
			StageDir:       devStage,
		}); err != nil {
			t.Fatalf("dev current version should be allowed to stage signed release: %v", err)
		}
	})

	t.Run("malformed_repo_slug_rejected_before_network", func(t *testing.T) {
		fx := newSignedReleaseFixture(t, "v0.2.0", "linux", "amd64", nil, nil)
		c := fx.client("linux", "amd64")
		c.Repo = "../evil?x=1"
		_, err := c.FetchAndVerifyManifest(t.Context(), ManifestFetchOptions{})
		if !errors.Is(err, ErrManifestInvalid) {
			t.Fatalf("expected ErrManifestInvalid for malformed repo slug, got %v", err)
		}
		if fx.latestHits.Load() != 0 {
			t.Fatalf("malformed repo slug must fail before network, got %d requests", fx.latestHits.Load())
		}
	})

	t.Run("decompressed_limit_enforced_over_http_via_shared_walker", func(t *testing.T) {
		fx := newSignedReleaseFixture(t, "v0.2.0", "linux", "amd64", nil, nil)
		c := fx.client("linux", "amd64")
		c.ArchiveLimits = ArchiveLimits{
			MaxCompressedBytes:   MaxCompressedArchiveBytes,
			MaxDecompressedBytes: 2048, // smaller than valid tar stream (~8 KiB)
			MaxEntryBytes:        MaxExtractedFileBytes,
		}
		stageDir := filepath.Join(t.TempDir(), "decomp-limit")
		_, err := c.DownloadAndStage(t.Context(), StageRequest{
			Tag:      "v0.2.0",
			Role:     "control-plane",
			StageDir: stageDir,
		})
		if !errors.Is(err, ErrDecompressedLimitExceeded) {
			t.Fatalf("expected ErrDecompressedLimitExceeded, got %v", err)
		}
		if _, statErr := os.Lstat(stageDir); !os.IsNotExist(statErr) {
			t.Fatalf("stage dir must not exist on decompressed-limit failure, stat err=%v", statErr)
		}
	})

	t.Run("concurrent_stage_same_dest_atomic_winner_and_clean_loser", func(t *testing.T) {
		fx := newSignedReleaseFixture(t, "v0.2.0", "linux", "amd64", nil, nil)
		c := fx.client("linux", "amd64")
		stageDir := filepath.Join(t.TempDir(), "race-stage")

		start := make(chan struct{})
		errs := make(chan error, 2)
		var wg sync.WaitGroup
		for range 2 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				_, err := c.DownloadAndStage(t.Context(), StageRequest{
					Tag:      "v0.2.0",
					Role:     "join",
					StageDir: stageDir,
				})
				errs <- err
			}()
		}
		close(start)
		wg.Wait()
		close(errs)

		var successes, existsErrs int
		for err := range errs {
			switch {
			case err == nil:
				successes++
			case errors.Is(err, ErrStageExists):
				existsErrs++
			default:
				t.Fatalf("unexpected concurrent stage error: %v", err)
			}
		}
		if successes != 1 || existsErrs != 1 {
			t.Fatalf("expected 1 success and 1 ErrStageExists, got successes=%d existsErrs=%d", successes, existsErrs)
		}
		for _, mustExist := range []string{"bin/wefty", "bin/wefty-agent", "skills/wefty/SKILL.md"} {
			if _, err := os.Stat(filepath.Join(stageDir, filepath.FromSlash(mustExist))); err != nil {
				t.Fatalf("published stage dir missing %s: %v", mustExist, err)
			}
		}
	})

	t.Run("missing_parent_fails_without_creating_parent_dirs", func(t *testing.T) {
		fx := newSignedReleaseFixture(t, "v0.2.0", "linux", "amd64", nil, nil)
		c := fx.client("linux", "amd64")
		missingRoot := filepath.Join(t.TempDir(), "does-not-exist")
		stageDir := filepath.Join(missingRoot, "nested", "stage")
		_, err := c.DownloadAndStage(t.Context(), StageRequest{
			Tag:      "v0.2.0",
			Role:     "join",
			StageDir: stageDir,
		})
		if !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("expected os.ErrNotExist for missing parent, got %v", err)
		}
		if _, statErr := os.Lstat(missingRoot); !os.IsNotExist(statErr) {
			t.Fatalf("missing parent root must never be created, stat err=%v", statErr)
		}
		if fx.archiveHits.Load() != 0 {
			t.Fatalf("missing parent must fail before archive download, got %d downloads", fx.archiveHits.Load())
		}
	})

	t.Run("existing_empty_dest_and_race_no_replace_preserve_inode", func(t *testing.T) {
		parent := t.TempDir()
		emptyDest := filepath.Join(parent, "empty-dest")
		if err := os.Mkdir(emptyDest, 0o700); err != nil {
			t.Fatal(err)
		}
		beforeInfo, err := os.Lstat(emptyDest)
		if err != nil {
			t.Fatal(err)
		}
		beforeIno := beforeInfo.Sys().(*syscall.Stat_t).Ino

		// Direct kernel-level no-replace check: even bypassing pre-Lstat, promoting
		// over an existing EMPTY directory must fail with ErrStageExists and keep
		// the exact existing empty directory inode untouched.
		srcDir := filepath.Join(parent, "src-dir")
		if err := os.Mkdir(srcDir, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(srcDir, "marker"), []byte("new"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := renameDirNoReplace(srcDir, emptyDest); !errors.Is(err, ErrStageExists) {
			t.Fatalf("renameDirNoReplace over empty dir: want ErrStageExists, got %v", err)
		}
		afterInfo, err := os.Lstat(emptyDest)
		if err != nil {
			t.Fatal(err)
		}
		if afterIno := afterInfo.Sys().(*syscall.Stat_t).Ino; afterIno != beforeIno {
			t.Fatalf("empty destination inode changed from %d to %d (was replaced!)", beforeIno, afterIno)
		}
		entries, err := os.ReadDir(emptyDest)
		if err != nil || len(entries) != 0 {
			t.Fatalf("empty destination should remain empty, got entries=%v err=%v", entries, err)
		}
		_ = os.RemoveAll(srcDir)

		// Full DownloadAndStage against existing empty destination.
		fx := newSignedReleaseFixture(t, "v0.2.0", "linux", "amd64", nil, nil)
		c := fx.client("linux", "amd64")
		_, err = c.DownloadAndStage(t.Context(), StageRequest{
			Tag:      "v0.2.0",
			Role:     "join",
			StageDir: emptyDest,
		})
		if !errors.Is(err, ErrStageExists) {
			t.Fatalf("DownloadAndStage over empty dir: want ErrStageExists, got %v", err)
		}
		afterInfo2, err := os.Lstat(emptyDest)
		if err != nil {
			t.Fatal(err)
		}
		if afterInfo2.Sys().(*syscall.Stat_t).Ino != beforeIno {
			t.Fatalf("empty destination inode changed on DownloadAndStage refusal")
		}
		parentEntries, err := os.ReadDir(parent)
		if err != nil || len(parentEntries) != 1 || parentEntries[0].Name() != "empty-dest" {
			t.Fatalf("expected no leftover scratch in parent, got %v (err=%v)", parentEntries, err)
		}
	})

	t.Run("concurrent_empty_dir_creator_never_overwritten", func(t *testing.T) {
		fx := newSignedReleaseFixture(t, "v0.2.0", "linux", "amd64", nil, nil)
		c := fx.client("linux", "amd64")
		parent := t.TempDir()
		stageDir := filepath.Join(parent, "race-empty")

		var wg sync.WaitGroup
		start := make(chan struct{})
		var stageErr, mkdirErr error
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-start
			_, stageErr = c.DownloadAndStage(t.Context(), StageRequest{
				Tag:      "v0.2.0",
				Role:     "join",
				StageDir: stageDir,
			})
		}()
		go func() {
			defer wg.Done()
			<-start
			mkdirErr = os.Mkdir(stageDir, 0o700)
		}()
		close(start)
		wg.Wait()

		switch {
		case stageErr == nil && errors.Is(mkdirErr, os.ErrExist):
			// Stager won cleanly; verify published contents.
			if _, err := os.Stat(filepath.Join(stageDir, "bin", "wefty")); err != nil {
				t.Fatalf("winner stage dir missing bin/wefty: %v", err)
			}
		case errors.Is(stageErr, ErrStageExists) && mkdirErr == nil:
			// Empty-dir creator won; verify stager did NOT replace it with binaries.
			entries, err := os.ReadDir(stageDir)
			if err != nil || len(entries) != 0 {
				t.Fatalf("empty dir winner was overwritten! entries=%v err=%v", entries, err)
			}
		default:
			t.Fatalf("unexpected race outcome: stageErr=%v mkdirErr=%v", stageErr, mkdirErr)
		}
		// Verify zero leftover scratch dirs in parent.
		parentEntries, err := os.ReadDir(parent)
		if err != nil || len(parentEntries) != 1 || parentEntries[0].Name() != "race-empty" {
			t.Fatalf("leftover scratch in parent after race: %v (err=%v)", parentEntries, err)
		}
	})
}

func TestOnlineAndAdvisoryRejectWholeInvalidManifestWithSiblingBadTarget(t *testing.T) {
	fx := newSignedReleaseFixture(t, "v0.2.0", "linux", "amd64", nil, func(m *Manifest) {
		// Valid linux/amd64 target already exists; add an INVALID darwin/arm64 sibling target
		// (apple_notarized: true with missing apple_team_id + mismatched archive URL).
		badTarget := m.Targets["linux/amd64"]
		badTarget.Archive = ArchiveName("v0.2.0", "darwin", "arm64")
		badTarget.URL = "https://evil.example.com/wefty.tar.gz"
		badTarget.AppleNotarized = true
		badTarget.AppleTeamID = ""
		m.Targets["darwin/arm64"] = badTarget
	})
	c := fx.client("linux", "amd64")

	// Online fetch/stage on linux/amd64 must reject the entire invalid manifest.
	if _, err := c.FetchAndVerifyManifest(t.Context(), ManifestFetchOptions{Tag: "v0.2.0"}); !errors.Is(err, ErrManifestInvalid) {
		t.Fatalf("FetchAndVerifyManifest must reject invalid sibling target, got %v", err)
	}
	stageDir := filepath.Join(t.TempDir(), "should-not-exist")
	if _, err := c.DownloadAndStage(t.Context(), StageRequest{
		Tag:      "v0.2.0",
		Role:     "join",
		StageDir: stageDir,
	}); !errors.Is(err, ErrManifestInvalid) {
		t.Fatalf("DownloadAndStage must reject invalid sibling target, got %v", err)
	}
	if _, statErr := os.Lstat(stageDir); !os.IsNotExist(statErr) {
		t.Fatalf("stageDir must not be created on invalid manifest, statErr=%v", statErr)
	}

	// Advisory update check must return UpdateStateUnverified (NEVER up_to_date).
	chk := c.CheckForUpdate(t.Context(), UpdateCheckRequest{CurrentVersion: "v0.2.0"})
	if chk.State != UpdateStateUnverified || chk.Reason == "" {
		t.Fatalf("CheckForUpdate on invalid sibling target must return unverified (not up_to_date), got %+v", chk)
	}
	if fx.archiveHits.Load() != 0 {
		t.Fatalf("must not download any tarball when manifest validation fails, got %d", fx.archiveHits.Load())
	}
}

func TestProductionTransportTLSGuaranteesAndNoSecretCookiePropagation(t *testing.T) {
	// 1. Verify Client exposes no exported HTTPClient or Transport override.
	clientType := reflect.TypeOf(Client{})
	for _, forbidden := range []string{"HTTPClient", "Transport", "AllowLoopbackHTTP", "AllowTestOnly", "CodesignRunner"} {
		if _, exists := clientType.FieldByName(forbidden); exists {
			t.Fatalf("Client must not export %s (would allow bypassing production guarantees)", forbidden)
		}
	}

	// 2. Verify DefaultClient constructs and retains validated TLS >= 1.2 transport + no cookie jar.
	dc := DefaultClient()
	tr, ok := dc.effectiveTransport().(*http.Transport)
	if !ok || tr == nil {
		t.Fatalf("DefaultClient must retain *http.Transport, got %T", dc.effectiveTransport())
	}
	if tr.TLSClientConfig == nil || tr.TLSClientConfig.MinVersion != tls.VersionTLS12 || tr.TLSClientConfig.InsecureSkipVerify {
		t.Fatalf("production transport TLS config weakened: %+v", tr.TLSClientConfig)
	}
	if dc.effectiveTransport() != tr {
		t.Fatalf("DefaultClient must retain the same production transport instance")
	}
	hc := dc.httpClient(false)
	if hc.Jar != nil {
		t.Fatalf("production http.Client must have nil Jar (no cookie storage)")
	}
	if hc.CheckRedirect == nil {
		t.Fatalf("production http.Client must retain CheckRedirect policy")
	}

	// 3. Verify production transport actively rejects untrusted self-signed TLS certs.
	tlsSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer tlsSrv.Close()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, tlsSrv.URL, nil)
	if err != nil {
		t.Fatal(err)
	}
	if resp, err := tr.RoundTrip(req); err == nil {
		_ = resp.Body.Close()
		t.Fatalf("production transport must reject untrusted self-signed TLS certificate")
	}

	// 4. Verify zero cookie/credential propagation across redirects and subsequent requests.
	var observedHeaders []http.Header
	var mu sync.Mutex
	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		observedHeaders = append(observedHeaders, r.Header.Clone())
		mu.Unlock()
		switch r.URL.Path {
		case "/hop1":
			http.SetCookie(w, &http.Cookie{Name: "session", Value: "secret-cookie"})
			http.Redirect(w, r, srv.URL+"/hop2", http.StatusFound)
		case "/hop2":
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("ok"))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	c := &Client{allowLoopbackHTTP: true}
	data, err := c.fetchBounded(t.Context(), srv.URL+"/hop1", false, "application/octet-stream", 1024, "test", ErrDownloadFailed)
	if err != nil || string(data) != "ok" {
		t.Fatalf("expected redirected fetch to succeed, data=%q err=%v", string(data), err)
	}
	// Make a second request to prove Set-Cookie was not persisted across requests either.
	if _, err := c.fetchBounded(t.Context(), srv.URL+"/hop2", false, "application/octet-stream", 1024, "test", ErrDownloadFailed); err != nil {
		t.Fatalf("second fetch failed: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(observedHeaders) != 3 {
		t.Fatalf("expected 3 HTTP requests (hop1, hop2, second hop2), got %d", len(observedHeaders))
	}
	for i, h := range observedHeaders {
		for _, secretHdr := range []string{"Cookie", "Authorization", "Proxy-Authorization"} {
			if got := h.Get(secretHdr); got != "" {
				t.Fatalf("request %d leaked sensitive header %s=%q", i, secretHdr, got)
			}
		}
	}
}

func TestOverflowSafeSemVerRejectedBeforePolicyAndAdvisories(t *testing.T) {
	// MaxInt32 boundary succeeds cleanly.
	if v, ch, err := ParseReleaseTag("v2147483647.2147483647.2147483647"); err != nil || ch != "stable" || v.Major != MaxSemVerComponent {
		t.Fatalf("expected MaxSemVerComponent boundary to parse, got v=%+v ch=%q err=%v", v, ch, err)
	}
	// Overflowing components (> MaxInt32 / > MaxInt64) must fail with ErrManifestInvalid + ErrVersionOutOfRange.
	for _, bad := range []string{
		"v2147483648.0.0",
		"v0.2147483648.0",
		"v0.0.2147483648",
		"v99999999999999999999999999.0.0",
		"v1.0.0-rc.99999999999999999999999",
	} {
		_, _, err := ParseReleaseTag(bad)
		if !errors.Is(err, ErrManifestInvalid) || !errors.Is(err, ErrVersionOutOfRange) {
			t.Fatalf("ParseReleaseTag(%q): want ErrManifestInvalid+ErrVersionOutOfRange, got %v", bad, err)
		}
		if _, err := CompareReleaseTags(bad, "v0.2.0", false); !errors.Is(err, ErrVersionOutOfRange) {
			t.Fatalf("CompareReleaseTags(%q, v0.2.0): want ErrVersionOutOfRange, got %v", bad, err)
		}
	}
	if _, err := CompareReleaseTags("v0.0.0-test.99999999999999999999999", "v0.2.0", true); !errors.Is(err, ErrVersionOutOfRange) {
		t.Fatalf("overflowing numeric -test tag: want ErrVersionOutOfRange, got %v", err)
	}
	if _, err := CompareReleaseTags("v0.0.0-test.123456789012", "v0.2.0", true); !errors.Is(err, ErrVersionOutOfRange) {
		t.Fatalf("12-digit all-numeric -test tag without alpha prefix: want ErrVersionOutOfRange, got %v", err)
	}
	// Explicitly alphanumeric hash-prefixed test tags (as built by release-validate.yml)
	// stay valid even when the 12-char git SHA prefix is all digits, while production
	// ParseReleaseTag continues to reject all -test.* tags.
	for _, alphaTestTag := range []string{"v0.0.0-test.g123456789012", "v0.0.0-test.g999999999999"} {
		cmp, err := CompareReleaseTags(alphaTestTag, "v0.2.0", true)
		if err != nil || cmp >= 0 {
			t.Fatalf("CompareReleaseTags(%q, v0.2.0, allowTest=true) = (%d, %v), want (<0, nil)", alphaTestTag, cmp, err)
		}
		if _, _, err := ParseReleaseTag(alphaTestTag); !errors.Is(err, ErrManifestInvalid) {
			t.Fatalf("production ParseReleaseTag(%q) must still reject test tag, got %v", alphaTestTag, err)
		}
	}

	// Online staging and advisory checks must reject out-of-range CurrentVersion / AntiDowngradeFloor / latest tag.
	fx := newSignedReleaseFixture(t, "v0.2.0", "linux", "amd64", nil, nil)
	c := fx.client("linux", "amd64")

	// Out-of-range CurrentVersion must NOT silently skip anti-downgrade.
	stageDir := filepath.Join(t.TempDir(), "overflow-cur")
	if _, err := c.DownloadAndStage(t.Context(), StageRequest{
		Tag:            "v0.2.0",
		CurrentVersion: "v99999999999999999999999999.0.0",
		Role:           "join",
		StageDir:       stageDir,
	}); !errors.Is(err, ErrVersionOutOfRange) {
		t.Fatalf("DownloadAndStage with out-of-range CurrentVersion: want ErrVersionOutOfRange, got %v", err)
	}

	// Out-of-range CurrentVersion in CheckForUpdate must return UpdateStateUnverified (never non_release_build/up_to_date).
	chk := c.CheckForUpdate(t.Context(), UpdateCheckRequest{CurrentVersion: "v99999999999999999999999999.0.0"})
	if chk.State != UpdateStateUnverified || chk.Reason == "" {
		t.Fatalf("CheckForUpdate with out-of-range CurrentVersion must return unverified, got %+v", chk)
	}

	// Out-of-range latest release tag from API must return UpdateStateUnverified.
	fx.mu.Lock()
	fx.latestPayload = []byte(`{"tag_name":"v99999999999999999999999999.0.0","draft":false,"prerelease":false}`)
	fx.mu.Unlock()
	chk2 := c.CheckForUpdate(t.Context(), UpdateCheckRequest{CurrentVersion: "v0.2.0"})
	if chk2.State != UpdateStateUnverified || chk2.Reason == "" {
		t.Fatalf("CheckForUpdate with out-of-range latest tag must return unverified, got %+v", chk2)
	}
}
