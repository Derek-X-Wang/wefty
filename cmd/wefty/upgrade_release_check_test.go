package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/Derek-X-Wang/wefty/internal/connprofile"
	"github.com/Derek-X-Wang/wefty/internal/releaseverify"
	"github.com/Derek-X-Wang/wefty/internal/serviceplan"
)

// snapshotTree captures EVERY path, file mode, and SHA-256 content digest under
// root with ZERO exclusions (including .sqlite, .sqlite-wal, and .sqlite-shm)
// so read-only tests prove zero mutation anywhere inside $HOME.
func snapshotTree(t *testing.T, root string) map[string]string {
	t.Helper()
	snap := map[string]string{}
	err := filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(root, p)
		if err != nil {
			return err
		}
		info, err := os.Lstat(p)
		if err != nil {
			return err
		}
		if info.Mode()&os.ModeSymlink != 0 {
			target, _ := os.Readlink(p)
			snap[rel] = "symlink:" + target
			return nil
		}
		if info.IsDir() {
			snap[rel] = "dir:" + info.Mode().Perm().String()
			return nil
		}
		if info.Mode().IsRegular() {
			data, err := os.ReadFile(p)
			if err != nil {
				return err
			}
			sum := sha256.Sum256(data)
			snap[rel] = "file:" + info.Mode().Perm().String() + ":" + hex.EncodeToString(sum[:])
			return nil
		}
		snap[rel] = "other:" + info.Mode().String()
		return nil
	})
	if err != nil {
		t.Fatalf("snapshotTree(%s): %v", root, err)
	}
	return snap
}

func assertTreeUnchanged(t *testing.T, root string, before map[string]string) {
	t.Helper()
	after := snapshotTree(t, root)
	if !reflect.DeepEqual(before, after) {
		for k, v := range before {
			if av, ok := after[k]; !ok {
				t.Errorf("read-only check deleted path %q", k)
			} else if av != v {
				t.Errorf("read-only check modified path %q: before=%s after=%s", k, v, av)
			}
		}
		for k, v := range after {
			if _, ok := before[k]; !ok {
				t.Errorf("read-only check created unexpected path %q (%s)", k, v)
			}
		}
		t.Fatalf("read-only check mutated $HOME tree")
	}
}

func fakeReadOnlyStageSeam(t *testing.T, version string, seenReq *releaseverify.StageRequest, seenStageDir *string) func(context.Context, releaseverify.StageRequest) (releaseverify.StagedRelease, error) {
	t.Helper()
	return func(_ context.Context, req releaseverify.StageRequest) (releaseverify.StagedRelease, error) {
		if seenReq != nil {
			*seenReq = req
		}
		if seenStageDir != nil {
			*seenStageDir = req.StageDir
		}
		if err := os.Mkdir(req.StageDir, 0o700); err != nil {
			return releaseverify.StagedRelease{}, err
		}
		binDir := filepath.Join(req.StageDir, "bin")
		skillsDir := filepath.Join(req.StageDir, "skills")
		if err := os.MkdirAll(binDir, 0o700); err != nil {
			return releaseverify.StagedRelease{}, err
		}
		if err := os.MkdirAll(filepath.Join(skillsDir, "wefty"), 0o700); err != nil {
			return releaseverify.StagedRelease{}, err
		}
		bins := releaseverify.RoleBinaries["control-plane"]
		if req.Role == "join" {
			bins = releaseverify.RoleBinaries["join"]
		}
		for _, name := range bins {
			script := "#!/bin/sh\nif [ \"$1\" = \"--profile-preflight\" ]; then\n  for a in \"$@\"; do\n    case \"$a\" in\n      --plain) echo \"profile-readable plain\"; exit 0;;\n      --role=*) echo \"profile-readable ${a#--role=}\"; exit 0;;\n    esac\n  done\nfi\necho " + version + "\n"
			if err := os.WriteFile(filepath.Join(binDir, name), []byte(script), 0o755); err != nil {
				return releaseverify.StagedRelease{}, err
			}
		}
		if err := os.WriteFile(filepath.Join(skillsDir, "wefty", "SKILL.md"), []byte("# signed release skill "+version+"\n"), 0o644); err != nil {
			return releaseverify.StagedRelease{}, err
		}
		return releaseverify.StagedRelease{
			Verified: releaseverify.VerifiedManifest{
				Manifest: releaseverify.Manifest{
					Tag:     version,
					Version: version,
					Commit:  strings.Repeat("a", 40),
					KeyID:   "wefty-test-2026",
				},
				ManifestSHA256: "sha256:" + strings.Repeat("b", 64),
				Signature: releaseverify.VerifySignatureResult{
					Key: releaseverify.TrustedKey{ID: "wefty-test-2026"},
				},
			},
			Role:        req.Role,
			StageDir:    req.StageDir,
			BinariesDir: binDir,
			SkillsDir:   skillsDir,
		}, nil
	}
}

func TestExecuteUpgradeCheckReleaseFlagValidation(t *testing.T) {
	var out, errBuf bytes.Buffer
	cases := []struct {
		name string
		args []string
		want string
	}{
		{
			name: "no_signed_apply_release_flag",
			args: []string{"--release"},
			want: "flag provided but not defined",
		},
		{
			name: "no_allow_downgrade_apply_flag",
			args: []string{"--allow-downgrade"},
			want: "flag provided but not defined",
		},
		{
			name: "version_requires_check_release",
			args: []string{"--version", "v0.2.0"},
			want: "--version is only supported with read-only --check-release",
		},
		{
			name: "check_release_conflicts_with_commit",
			args: []string{"--check-release", "--commit", strings.Repeat("a", 40)},
			want: "--check-release is read-only and cannot be combined",
		},
		{
			name: "check_release_conflicts_with_rolling",
			args: []string{"--check-release", "--rolling"},
			want: "--check-release is read-only and cannot be combined",
		},
		{
			name: "check_release_conflicts_with_yes",
			args: []string{"--check-release", "--yes"},
			want: "--check-release is read-only and cannot be combined",
		},
		{
			name: "check_release_conflicts_with_drain_timeout",
			args: []string{"--check-release", "--drain-timeout", "30s"},
			want: "--check-release is read-only and cannot be combined",
		},
		{
			name: "invalid_version_tag",
			args: []string{"--check-release", "--version", "not-a-semver"},
			want: "not a valid release tag",
		},
		{
			name: "overflow_version_tag",
			args: []string{"--check-release", "--version", "v99999999999999999999999999.0.0"},
			want: "not a valid release tag",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			out.Reset()
			errBuf.Reset()
			err := executeUpgrade(t.Context(), globalOptions{}, tc.args, &out, &errBuf)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("executeUpgrade(%v): got err=%v, want substring %q", tc.args, err, tc.want)
			}
		})
	}
}

func TestSignedReleaseCheckUnconfiguredProductionTrustRefusesReadOnly(t *testing.T) {
	if releaseverify.DefaultToSignedReleases || releaseverify.SignedReleasesActive() || len(releaseverify.TrustedKeys) != 0 {
		t.Fatalf("production signed release defaults must remain inactive with empty keys")
	}

	run := func(t *testing.T, name string, makeFixture func(t *testing.T) *upgradeFixture, wantRole string) {
		t.Run(name, func(t *testing.T) {
			f := makeFixture(t)
			paths, _ := resolveSetupPaths(f.home)
			if err := os.Mkdir(filepath.Join(paths.data, ".upgrade-stale"), 0o700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(paths.config, upgradeDrainFile), []byte(`{"version":1,"marker":"keep"}`), 0o600); err != nil {
				t.Fatal(err)
			}
			before := snapshotTree(t, f.home)

			// Default host has stageReleaseCheck == nil -> calls production releaseverify.DefaultClient().
			rep, err := runSignedReleaseCheck(t.Context(), f.host, "v0.2.0")
			if !errors.Is(err, releaseverify.ErrNoTrustedKeys) {
				t.Fatalf("expected ErrNoTrustedKeys, got err=%v rep=%+v", err, rep)
			}
			if rep.Status != "refused" || rep.RefusalCode != "trust_not_configured" || rep.TrustConfigured || rep.TrustSource != "unconfigured_production" {
				t.Fatalf("unexpected refusal report: %+v", rep)
			}
			if rep.Role != wantRole || !rep.Checks.ReceiptValid || rep.Checks.SignatureAndStage || !rep.Checks.StatePreflightDeferred {
				t.Fatalf("unexpected check progress: %+v", rep)
			}
			if slices.Contains(f.events, "build") || f.observeCalls != 0 {
				t.Fatalf("read-only check must never fall back to build or observe live node: events=%v observe=%d", f.events, f.observeCalls)
			}
			assertTreeUnchanged(t, f.home, before)
		})
	}

	run(t, "plain_mac", newUpgradeFixture, "legacy-plain")
	run(t, "fleet_control_plane", func(t *testing.T) *upgradeFixture { return newFleetUpgradeFixture(t, serviceplan.ControlPlane) }, "control-plane")
	run(t, "fleet_join", func(t *testing.T) *upgradeFixture { return newFleetUpgradeFixture(t, serviceplan.Join) }, "join")
}

func TestSignedReleaseCheckFullPreflightAndZeroMutationWithLiveAndClosedWALDBs(t *testing.T) {
	run := func(t *testing.T, name string, makeFixture func(t *testing.T) *upgradeFixture, wantRole string, closeDBs bool) {
		t.Run(name, func(t *testing.T) {
			f := makeFixture(t)
			if closeDBs {
				// Close synthetic WAL DBs so any SQLite open would create/mutate -shm sidecars.
				for _, db := range f.databases {
					if err := db.Close(); err != nil {
						t.Fatal(err)
					}
				}
				f.databases = nil
			}
			paths, _ := resolveSetupPaths(f.home)
			if err := os.Mkdir(filepath.Join(paths.data, ".upgrade-stale"), 0o700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(paths.config, upgradeDrainFile), []byte(`{"version":1,"marker":"untouched"}`), 0o600); err != nil {
				t.Fatal(err)
			}
			if wantRole == "join" {
				profile, receipt, err := readFleetUpgradeInstall(paths, serviceplan.Join)
				if err != nil {
					t.Fatal(err)
				}
				plainProf := connprofile.Profile{
					Version:       profile.Version,
					Fabric:        "plain",
					PlainFabricID: "plain-converted",
					L1Address:     "127.0.0.1:4101",
					L3Address:     "127.0.0.1:4103",
					Identities:    profile.Identities,
				}
				history := &plainHistory{
					Directory:    filepath.Join(paths.data, plainHistoryFolder, profile.Identities.Node),
					ReadOnly:     true,
					NeverRestore: true,
				}
				receipt.History = history
				receiptRaw, _ := json.MarshalIndent(receipt, "", "  ")
				if err := os.WriteFile(filepath.Join(paths.config, setupManifestName), append(receiptRaw, '\n'), 0o600); err != nil {
					t.Fatal(err)
				}
				conv := plainConversion{
					Version: 1,
					Phase:   "joining",
					NodeID:  profile.Identities.Node,
					Profile: plainProf,
					History: *history,
					Services: []plainConversionService{
						{Label: setupL1Label, Plist: []byte("<plist/>")},
						{Label: setupL3Label, Plist: []byte("<plist/>")},
						{Label: setupNodeAgentLabel, Plist: []byte("<plist/>")},
					},
				}
				convRaw, _ := json.MarshalIndent(conv, "", "  ")
				if err := os.WriteFile(filepath.Join(paths.config, plainConversionName), append(convRaw, '\n'), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			// Zero-exclusion snapshot of the entire $HOME tree (including .sqlite, -wal, -shm).
			beforeTree := snapshotTree(t, f.home)

			var gotReq releaseverify.StageRequest
			var usedStageDir string
			host := f.host
			opCopy := *host.upgrade
			opCopy.stageReleaseCheck = fakeReadOnlyStageSeam(t, "v0.2.0", &gotReq, &usedStageDir)
			host.upgrade = &opCopy

			rep, err := runSignedReleaseCheck(t.Context(), host, "v0.2.0")
			if err != nil {
				t.Fatalf("runSignedReleaseCheck(%s) failed: %v (rep=%+v)", name, err, rep)
			}
			if rep.Status != "passed" || rep.Mode != "read_only_check" || rep.TrustConfigured || rep.TrustSource != "injected_test_seam" {
				t.Fatalf("unexpected pass report: %+v", rep)
			}
			if rep.Role != wantRole || gotReq.Role != wantRole || rep.CandidateVersion != "v0.2.0" || rep.SigningKeyID != "wefty-test-2026" {
				t.Fatalf("unexpected identity/role: rep=%+v req=%+v", rep, gotReq)
			}
			if !rep.Checks.ReceiptValid || !rep.Checks.SignatureAndStage || !rep.Checks.BinaryVersionMatch || !rep.Checks.ProfilePreflight || !rep.Checks.StatePreflightDeferred || !rep.Checks.SkillsValidated {
				t.Fatalf("expected all read-only checks true and state deferred: %+v", rep.Checks)
			}
			if strings.HasPrefix(usedStageDir, f.home) {
				t.Fatalf("ephemeral scratch must stay outside $HOME: %s", usedStageDir)
			}
			if _, statErr := os.Stat(filepath.Dir(usedStageDir)); !os.IsNotExist(statErr) {
				t.Fatalf("ephemeral scratch dir was not cleaned up on success: %s (err=%v)", filepath.Dir(usedStageDir), statErr)
			}
			if f.observeCalls != 0 || slices.Contains(f.events, "build") {
				t.Fatalf("read-only check must not observe/mutate live node or run source build")
			}
			// Assert literally zero bytes changed anywhere in $HOME (including SQLite -shm sidecars).
			assertTreeUnchanged(t, f.home, beforeTree)
		})
	}

	run(t, "plain_mac_live_wal", newUpgradeFixture, "legacy-plain", false)
	run(t, "plain_mac_closed_wal", newUpgradeFixture, "legacy-plain", true)
	run(t, "fleet_control_plane_closed_wal", func(t *testing.T) *upgradeFixture { return newFleetUpgradeFixture(t, serviceplan.ControlPlane) }, "control-plane", true)
	run(t, "fleet_join", func(t *testing.T) *upgradeFixture { return newFleetUpgradeFixture(t, serviceplan.Join) }, "join", true)
}

func TestSignedReleaseCheckUnsafeTMPDIRAndCleanupErrors(t *testing.T) {
	t.Run("tmpdir_symlink_into_home_refused_before_mkdir", func(t *testing.T) {
		f := newUpgradeFixture(t)
		before := snapshotTree(t, f.home)
		linkDir := filepath.Join(t.TempDir(), "tmp-link-home")
		if err := os.Symlink(f.home, linkDir); err != nil {
			t.Fatal(err)
		}
		t.Setenv("TMPDIR", linkDir)

		stagedCalled := false
		host := f.host
		opCopy := *host.upgrade
		opCopy.stageReleaseCheck = func(_ context.Context, _ releaseverify.StageRequest) (releaseverify.StagedRelease, error) {
			stagedCalled = true
			return releaseverify.StagedRelease{}, errors.New("should not be reached")
		}
		host.upgrade = &opCopy

		rep, err := runSignedReleaseCheck(t.Context(), host, "v0.2.0")
		if err == nil || rep.Status != "refused" || rep.RefusalCode != "scratch_unsafe" || stagedCalled {
			t.Fatalf("expected scratch_unsafe refusal before mkdir/staging, got rep=%+v err=%v staged=%v", rep, err, stagedCalled)
		}
		assertTreeUnchanged(t, f.home, before)
	})

	t.Run("tmpdir_symlink_into_data_dir_refused_before_mkdir", func(t *testing.T) {
		f := newUpgradeFixture(t)
		paths, _ := resolveSetupPaths(f.home)
		before := snapshotTree(t, f.home)
		linkDir := filepath.Join(t.TempDir(), "tmp-link-data")
		if err := os.Symlink(paths.data, linkDir); err != nil {
			t.Fatal(err)
		}
		t.Setenv("TMPDIR", linkDir)

		rep, err := runSignedReleaseCheck(t.Context(), f.host, "v0.2.0")
		if err == nil || rep.Status != "refused" || rep.RefusalCode != "scratch_unsafe" {
			t.Fatalf("expected scratch_unsafe refusal for TMPDIR->data, got rep=%+v err=%v", rep, err)
		}
		assertTreeUnchanged(t, f.home, before)
	})

	t.Run("nonexistent_tmpdir_refused_before_mkdir", func(t *testing.T) {
		f := newUpgradeFixture(t)
		before := snapshotTree(t, f.home)
		t.Setenv("TMPDIR", filepath.Join(t.TempDir(), "missing-tmpdir"))

		rep, err := runSignedReleaseCheck(t.Context(), f.host, "v0.2.0")
		if err == nil || rep.Status != "refused" || rep.RefusalCode != "scratch_unsafe" {
			t.Fatalf("expected scratch_unsafe refusal for missing TMPDIR, got rep=%+v err=%v", rep, err)
		}
		assertTreeUnchanged(t, f.home, before)
	})

	t.Run("cleanup_error_after_passing_checks_fails_truthfully", func(t *testing.T) {
		f := newUpgradeFixture(t)
		var scratchDir string
		host := f.host
		opCopy := *host.upgrade
		opCopy.stageReleaseCheck = fakeReadOnlyStageSeam(t, "v0.2.0", nil, &scratchDir)
		opCopy.removeCheckScratch = func(dir string) error {
			// Actually remove after test cleanup, while injecting a deterministic cleanup error.
			t.Cleanup(func() { _ = os.RemoveAll(dir) })
			return errors.New("injected scratch removal failure")
		}
		host.upgrade = &opCopy

		rep, err := runSignedReleaseCheck(t.Context(), host, "v0.2.0")
		if err == nil || !strings.Contains(err.Error(), "injected scratch removal failure") {
			t.Fatalf("expected cleanup error, got err=%v", err)
		}
		if rep.Status != "refused" || rep.RefusalCode != "cleanup_failed" || !strings.Contains(rep.RefusalReason, "injected scratch removal failure") {
			t.Fatalf("cleanup failure must not leave passed report, got %+v", rep)
		}
	})

	t.Run("cleanup_error_after_check_refusal_preserves_both_diagnostics", func(t *testing.T) {
		f := newUpgradeFixture(t)
		host := f.host
		opCopy := *host.upgrade
		base := fakeReadOnlyStageSeam(t, "v0.2.0", nil, nil)
		opCopy.stageReleaseCheck = func(ctx context.Context, req releaseverify.StageRequest) (releaseverify.StagedRelease, error) {
			staged, err := base(ctx, req)
			if err != nil {
				return staged, err
			}
			_ = os.Remove(filepath.Join(staged.SkillsDir, "wefty", "SKILL.md"))
			return staged, nil
		}
		opCopy.removeCheckScratch = func(dir string) error {
			t.Cleanup(func() { _ = os.RemoveAll(dir) })
			return errors.New("injected cleanup failure")
		}
		host.upgrade = &opCopy

		rep, err := runSignedReleaseCheck(t.Context(), host, "v0.2.0")
		if err == nil || !strings.Contains(err.Error(), "SKILL.md") || !strings.Contains(err.Error(), "injected cleanup failure") {
			t.Fatalf("expected both original diagnostic and cleanup error, got err=%v", err)
		}
		if rep.Status != "refused" || rep.RefusalCode != "skills_invalid" || !strings.Contains(rep.RefusalReason, "injected cleanup failure") {
			t.Fatalf("expected skills_invalid preserved with cleanup reason appended, got %+v", rep)
		}
	})
}

func TestSignedReleaseCheckRefusalPathsAndScratchCleanup(t *testing.T) {
	cases := []struct {
		name     string
		wantCode string
		mutate   func(t *testing.T, f *upgradeFixture, staged releaseverify.StagedRelease) error
		stageErr error
	}{
		{
			name:     "downgrade_refused",
			wantCode: "downgrade_refused",
			stageErr: releaseverify.ErrDowngradeRefused,
		},
		{
			name:     "signature_invalid",
			wantCode: "signature_invalid",
			stageErr: releaseverify.ErrSignatureInvalid,
		},
		{
			name:     "binary_version_mismatch",
			wantCode: "binary_version_failed",
			mutate: func(t *testing.T, f *upgradeFixture, _ releaseverify.StagedRelease) error {
				f.failure = "version"
				return nil
			},
		},
		{
			name:     "plain_profile_preflight_failed",
			wantCode: "profile_preflight_failed",
			mutate: func(t *testing.T, _ *upgradeFixture, staged releaseverify.StagedRelease) error {
				bad := "#!/bin/sh\nif [ \"$1\" = \"--profile-preflight\" ]; then exit 2; fi\necho v0.2.0\n"
				return os.WriteFile(filepath.Join(staged.BinariesDir, "wefty-agent"), []byte(bad), 0o755)
			},
		},
		{
			name:     "missing_skill_file",
			wantCode: "skills_invalid",
			mutate: func(t *testing.T, _ *upgradeFixture, staged releaseverify.StagedRelease) error {
				return os.Remove(filepath.Join(staged.SkillsDir, "wefty", "SKILL.md"))
			},
		},
		{
			name:     "empty_skill_file",
			wantCode: "skills_invalid",
			mutate: func(t *testing.T, _ *upgradeFixture, staged releaseverify.StagedRelease) error {
				return os.WriteFile(filepath.Join(staged.SkillsDir, "wefty", "SKILL.md"), nil, 0o644)
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newUpgradeFixture(t)
			before := snapshotTree(t, f.home)

			var usedStageDir string
			host := f.host
			opCopy := *host.upgrade
			base := fakeReadOnlyStageSeam(t, "v0.2.0", nil, &usedStageDir)
			opCopy.stageReleaseCheck = func(ctx context.Context, req releaseverify.StageRequest) (releaseverify.StagedRelease, error) {
				usedStageDir = req.StageDir
				if tc.stageErr != nil {
					return releaseverify.StagedRelease{}, tc.stageErr
				}
				staged, err := base(ctx, req)
				if err != nil {
					return staged, err
				}
				if tc.mutate != nil {
					if err := tc.mutate(t, f, staged); err != nil {
						return staged, err
					}
				}
				return staged, nil
			}
			host.upgrade = &opCopy

			rep, err := runSignedReleaseCheck(t.Context(), host, "v0.2.0")
			if err == nil {
				t.Fatalf("expected refusal %s, got success rep=%+v", tc.wantCode, rep)
			}
			if rep.Status != "refused" || rep.RefusalCode != tc.wantCode {
				t.Fatalf("got status=%q code=%q, want refused/%s (err=%v)", rep.Status, rep.RefusalCode, tc.wantCode, err)
			}
			if usedStageDir != "" {
				if _, statErr := os.Stat(filepath.Dir(usedStageDir)); !os.IsNotExist(statErr) {
					t.Fatalf("ephemeral scratch dir leaked on failure: %s (err=%v)", filepath.Dir(usedStageDir), statErr)
				}
			}
			assertTreeUnchanged(t, f.home, before)
		})
	}
}

func TestSignedReleaseCheckStrictReceiptValidationAndLegacyAndSource(t *testing.T) {
	badReceipts := []struct {
		name   string
		mutate func(t *testing.T, p string)
	}{
		{
			name:   "missing",
			mutate: func(t *testing.T, p string) { _ = os.Remove(p) },
		},
		{
			name:   "corrupt_json",
			mutate: func(t *testing.T, p string) { _ = os.WriteFile(p, []byte("{bad"), 0o600) },
		},
		{
			name:   "wrong_version",
			mutate: func(t *testing.T, p string) { _ = os.WriteFile(p, []byte(`{"version":2,"files":{}}`), 0o600) },
		},
		{
			name: "symlink",
			mutate: func(t *testing.T, p string) {
				_ = os.Rename(p, p+".real")
				_ = os.Symlink(p+".real", p)
			},
		},
		{
			name: "duplicate_installed_version",
			mutate: func(t *testing.T, p string) {
				_ = os.WriteFile(p, []byte(`{"version":1,"installed_version":"v0.9.0","installed_version":"v0.1.0","files":{}}`), 0o600)
			},
		},
		{
			name: "case_folded_conflicting_key",
			mutate: func(t *testing.T, p string) {
				_ = os.WriteFile(p, []byte(`{"version":1,"installed_version":"v0.9.0","Installed_Version":"v0.1.0","files":{}}`), 0o600)
			},
		},
		{
			name: "unknown_extra_field",
			mutate: func(t *testing.T, p string) {
				_ = os.WriteFile(p, []byte(`{"version":1,"unexpected_key":"x","files":{}}`), 0o600)
			},
		},
		{
			name: "unreadable_permissions",
			mutate: func(t *testing.T, p string) {
				_ = os.Chmod(p, 0o000)
				t.Cleanup(func() { _ = os.Chmod(p, 0o600) })
			},
		},
	}

	for _, tc := range badReceipts {
		t.Run(tc.name, func(t *testing.T) {
			f := newUpgradeFixture(t)
			paths, _ := resolveSetupPaths(f.home)
			tc.mutate(t, filepath.Join(paths.config, setupManifestName))

			stagedCalled := false
			host := f.host
			opCopy := *host.upgrade
			opCopy.stageReleaseCheck = func(_ context.Context, _ releaseverify.StageRequest) (releaseverify.StagedRelease, error) {
				stagedCalled = true
				return releaseverify.StagedRelease{}, errors.New("should not stage")
			}
			host.upgrade = &opCopy

			rep, err := runSignedReleaseCheck(t.Context(), host, "v0.2.0")
			if err == nil || rep.RefusalCode != "receipt_invalid" || stagedCalled {
				t.Fatalf("expected receipt_invalid before staging for %s, got rep=%+v err=%v staged=%v", tc.name, rep, err, stagedCalled)
			}
		})
	}

	t.Run("valid_legacy_v1_receipt_with_omitted_installed_version_passes", func(t *testing.T) {
		f := newUpgradeFixture(t)
		paths, _ := resolveSetupPaths(f.home)
		if err := os.WriteFile(filepath.Join(paths.config, setupManifestName), []byte("{\"version\":1,\"files\":{}}\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		host := f.host
		opCopy := *host.upgrade
		opCopy.stageReleaseCheck = fakeReadOnlyStageSeam(t, "v0.2.0", nil, nil)
		host.upgrade = &opCopy

		rep, err := runSignedReleaseCheck(t.Context(), host, "v0.2.0")
		if err != nil || rep.Status != "passed" || rep.CurrentVersion != "" {
			t.Fatalf("legacy v1 receipt with omitted installed_version should pass: rep=%+v err=%v", rep, err)
		}
	})

	t.Run("bare_and_pinned_source_upgrade_preserved", func(t *testing.T) {
		f := newUpgradeFixture(t)
		rep, err := runUpgrade(t.Context(), f.host, false, io.Discard)
		if err != nil || rep.Version != f.commit {
			t.Fatalf("bare source upgrade must remain unchanged: rep=%+v err=%v", rep, err)
		}
	})
}

// TestOwnerTryOutLocalSignedReleaseCheckReport demonstrates an isolated,
// zero-install, zero-credential local command try-out showing:
//  1. Real unconfigured-production refusal (source: unconfigured_production).
//  2. Real ephemeral Ed25519 OpenSSH signature verification via releaseverify.VerifySSHSig
//     and releaseverify.ValidateManifest inside the internal test seam (honestly
//     labeled trust_configured: false, source: injected_test_seam), with zero
//     mutation across the entire $HOME tree (zero snapshot exclusions).
func TestOwnerTryOutLocalSignedReleaseCheckReport(t *testing.T) {
	sshKeygen, err := exec.LookPath("ssh-keygen")
	if err != nil {
		t.Skip("ssh-keygen not installed")
	}
	f := newUpgradeFixture(t)
	for _, db := range f.databases {
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
	}
	f.databases = nil
	before := snapshotTree(t, f.home)

	// 1. Production unconfigured-trust try-out (human text): fails closed clearly.
	var prodOut bytes.Buffer
	err = executeReleaseCheckWithHost(t.Context(), f.host, "v0.2.0", globalOptions{}, &prodOut)
	if !errors.Is(err, releaseverify.ErrNoTrustedKeys) {
		t.Fatalf("expected ErrNoTrustedKeys in unconfigured production mode, got %v", err)
	}
	if !strings.Contains(prodOut.String(), "Production trust configured: false (source: unconfigured_production)") ||
		!strings.Contains(prodOut.String(), "Refusal [trust_not_configured]") ||
		!strings.Contains(prodOut.String(), "state_preflight=deferred_to_apply") {
		t.Fatalf("unexpected production refusal output:\n%s", prodOut.String())
	}
	t.Logf("--- Production unconfigured-trust refusal report ---\n%s", prodOut.String())

	// 2. Real ephemeral OpenSSH Ed25519 signature + manifest validation inside the
	//    internal test seam (distinguished honestly from configured production trust).
	keyDir := t.TempDir()
	keyPath := filepath.Join(keyDir, "ephemeral_ed25519")
	if out, err := exec.CommandContext(t.Context(), sshKeygen, "-q", "-t", "ed25519", "-N", "", "-f", keyPath).CombinedOutput(); err != nil {
		t.Fatalf("ssh-keygen keygen failed: %v: %s", err, out)
	}
	pubRaw, err := os.ReadFile(keyPath + ".pub")
	if err != nil {
		t.Fatal(err)
	}
	ephemeralKey := releaseverify.TrustedKey{
		ID:        "wefty-ephemeral-demo",
		PublicKey: strings.TrimSpace(string(pubRaw)),
		Status:    releaseverify.KeyActive,
		Role:      releaseverify.KeyRoleRelease,
	}

	platformKey := runtime.GOOS + "/" + runtime.GOARCH
	archiveName := releaseverify.ArchiveName("v0.2.0", runtime.GOOS, runtime.GOARCH)
	dummyDigest := releaseverify.FileDigest{SHA256: strings.Repeat("c", 64), Size: 128}
	manifest := releaseverify.Manifest{
		SchemaVersion: releaseverify.ManifestSchemaVersion,
		Repo:          releaseverify.DefaultRepo,
		Tag:           "v0.2.0",
		Version:       "v0.2.0",
		Commit:        strings.Repeat("a", 40),
		Channel:       "stable",
		PublishedAt:   "2026-12-14T00:00:00Z",
		GoVersion:     "1.27.4",
		KeyID:         ephemeralKey.ID,
		Skills:        map[string]releaseverify.FileDigest{releaseverify.SkillArchivePath: dummyDigest},
		Targets: map[string]releaseverify.TargetAsset{
			platformKey: {
				Archive: archiveName,
				URL:     releaseverify.FixedTagAssetURL(releaseverify.DefaultDownloadBaseURL, "v0.2.0", archiveName),
				SHA256:  strings.Repeat("d", 64),
				Size:    4096,
				Binaries: map[string]releaseverify.FileDigest{
					"wefty":       dummyDigest,
					"wefty-l1":    dummyDigest,
					"wefty-l3":    dummyDigest,
					"wefty-agent": dummyDigest,
				},
			},
		},
	}
	rawManifest, err := json.Marshal(manifest)
	if err != nil {
		t.Fatal(err)
	}
	manifestPath := filepath.Join(keyDir, releaseverify.ManifestFilename)
	if err := os.WriteFile(manifestPath, rawManifest, 0o600); err != nil {
		t.Fatal(err)
	}
	if out, err := exec.CommandContext(t.Context(), sshKeygen, "-Y", "sign", "-f", keyPath, "-n", releaseverify.SSHSigNamespace, manifestPath).CombinedOutput(); err != nil {
		t.Fatalf("ssh-keygen sign failed: %v: %s", err, out)
	}
	rawSig, err := os.ReadFile(manifestPath + ".sig")
	if err != nil {
		t.Fatal(err)
	}

	host := f.host
	opCopy := *host.upgrade
	baseSeam := fakeReadOnlyStageSeam(t, "v0.2.0", nil, nil)
	opCopy.stageReleaseCheck = func(ctx context.Context, req releaseverify.StageRequest) (releaseverify.StagedRelease, error) {
		sigRes, err := releaseverify.VerifySSHSig(rawManifest, rawSig, []releaseverify.TrustedKey{ephemeralKey}, ephemeralKey.ID, time.Now())
		if err != nil {
			return releaseverify.StagedRelease{}, err
		}
		target, err := releaseverify.ValidateManifest(manifest, releaseverify.ManifestValidationOptions{
			ExpectedRepo: releaseverify.DefaultRepo,
			ExpectedTag:  req.Tag,
			GOOS:         runtime.GOOS,
			GOARCH:       runtime.GOARCH,
		})
		if err != nil {
			return releaseverify.StagedRelease{}, err
		}
		staged, err := baseSeam(ctx, req)
		if err != nil {
			return staged, err
		}
		sum := sha256.Sum256(rawManifest)
		staged.Verified = releaseverify.VerifiedManifest{
			Manifest:       manifest,
			ManifestSHA256: "sha256:" + hex.EncodeToString(sum[:]),
			Target:         target,
			Signature:      sigRes,
			RawManifest:    rawManifest,
		}
		return staged, nil
	}
	host.upgrade = &opCopy

	var textOut bytes.Buffer
	if err := executeReleaseCheckWithHost(t.Context(), host, "v0.2.0", globalOptions{}, &textOut); err != nil {
		t.Fatalf("text check failed: %v", err)
	}
	if !strings.Contains(textOut.String(), "Signed release check (read_only_check): passed") ||
		!strings.Contains(textOut.String(), "Production trust configured: false (source: injected_test_seam)") ||
		!strings.Contains(textOut.String(), "Signing key ID: wefty-ephemeral-demo") ||
		!strings.Contains(textOut.String(), "state_preflight=deferred_to_apply") {
		t.Fatalf("unexpected text pass output:\n%s", textOut.String())
	}
	t.Logf("--- Ephemeral-key verified (injected_test_seam) read-only check report ---\n%s", textOut.String())

	var jsonOut bytes.Buffer
	if err := executeReleaseCheckWithHost(t.Context(), host, "v0.2.0", globalOptions{jsonOutput: true}, &jsonOut); err != nil {
		t.Fatalf("json check failed: %v", err)
	}
	var decoded releaseCheckReport
	if err := json.Unmarshal(jsonOut.Bytes(), &decoded); err != nil {
		t.Fatalf("decode json report: %v\n%s", err, jsonOut.String())
	}
	if decoded.Status != "passed" || decoded.TrustConfigured || decoded.TrustSource != "injected_test_seam" || decoded.SigningKeyID != "wefty-ephemeral-demo" || !decoded.Checks.StatePreflightDeferred || !decoded.Checks.SkillsValidated {
		t.Fatalf("unexpected json report: %+v", decoded)
	}

	// Prove literally zero files (including SQLite .sqlite/.sqlite-wal/.sqlite-shm) changed across all runs.
	assertTreeUnchanged(t, f.home, before)
}
