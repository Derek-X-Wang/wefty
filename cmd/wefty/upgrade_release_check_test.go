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
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/Derek-X-Wang/wefty/internal/connprofile"
	"github.com/Derek-X-Wang/wefty/internal/releaseverify"
	"github.com/Derek-X-Wang/wefty/internal/serviceplan"
	"github.com/Derek-X-Wang/wefty/internal/upgradestate"
)

// snapshotTree captures every path, file mode, and SHA-256 content digest under
// root so read-only tests prove zero mutation across $HOME (no locks, no stale
// scratch deletions, no receipt/drain/conversion/DB/binary changes).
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
		// SQLite WAL mode refreshes the transient .sqlite-shm shared-memory index
		// even on mode=ro reads; every other file (including .sqlite and .sqlite-wal,
		// receipts, drains, conversions, binaries, plists, and stale scratch) is
		// hashed byte-for-byte.
		if strings.HasSuffix(rel, ".sqlite-shm") {
			return nil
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
			// Plant stale scratch and a drain marker to prove read-only check never touches them.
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
			if rep.Role != wantRole || !rep.Checks.ReceiptValid || rep.Checks.SignatureAndStage {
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

func TestSignedReleaseCheckFullPreflightAndZeroMutationAcrossAllRoles(t *testing.T) {
	run := func(t *testing.T, name string, makeFixture func(t *testing.T) *upgradeFixture, wantRole string, expectStateDB bool) {
		t.Run(name, func(t *testing.T) {
			f := makeFixture(t)
			paths, _ := resolveSetupPaths(f.home)
			if err := os.Mkdir(filepath.Join(paths.data, ".upgrade-stale"), 0o700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(paths.config, upgradeDrainFile), []byte(`{"version":1,"marker":"untouched"}`), 0o600); err != nil {
				t.Fatal(err)
			}
			if wantRole == "join" {
				// Seed an authentic completed plain-conversion record; read-only check must NOT retire or mutate it.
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
			var beforeDBs []string
			if expectStateDB {
				for _, dbName := range []string{"l1.sqlite", "l3.sqlite"} {
					fp, err := upgradestate.Fingerprint(t.Context(), filepath.Join(paths.data, dbName))
					if err != nil {
						t.Fatal(err)
					}
					beforeDBs = append(beforeDBs, fp)
				}
			}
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
			if rep.Status != "passed" || rep.Mode != "read_only_check" || rep.TrustConfigured || rep.TrustSource != "test_seam" {
				t.Fatalf("unexpected pass report: %+v", rep)
			}
			if rep.Role != wantRole || gotReq.Role != wantRole || rep.CandidateVersion != "v0.2.0" || rep.SigningKeyID != "wefty-test-2026" {
				t.Fatalf("unexpected identity/role: rep=%+v req=%+v", rep, gotReq)
			}
			if !rep.Checks.ReceiptValid || !rep.Checks.SignatureAndStage || !rep.Checks.BinaryVersionMatch || !rep.Checks.ProfilePreflight || !rep.Checks.SkillsValidated {
				t.Fatalf("expected all core checks true: %+v", rep.Checks)
			}
			if expectStateDB && (!rep.Checks.StatePreflight || rep.Checks.StatePreflightNA) {
				t.Fatalf("expected StatePreflight=true for %s: %+v", name, rep.Checks)
			}
			if !expectStateDB && (rep.Checks.StatePreflight || !rep.Checks.StatePreflightNA) {
				t.Fatalf("expected StatePreflightNA=true for %s: %+v", name, rep.Checks)
			}
			// Ephemeral scratch must live outside $HOME and be removed after success.
			if strings.HasPrefix(usedStageDir, f.home) {
				t.Fatalf("ephemeral scratch must stay outside $HOME: %s", usedStageDir)
			}
			if _, statErr := os.Stat(filepath.Dir(usedStageDir)); !os.IsNotExist(statErr) {
				t.Fatalf("ephemeral scratch dir was not cleaned up on success: %s (err=%v)", filepath.Dir(usedStageDir), statErr)
			}
			if f.observeCalls != 0 || slices.Contains(f.events, "build") {
				t.Fatalf("read-only check must not observe/mutate live node or run source build")
			}
			if expectStateDB {
				for i, dbName := range []string{"l1.sqlite", "l3.sqlite"} {
					fp, err := upgradestate.Fingerprint(t.Context(), filepath.Join(paths.data, dbName))
					if err != nil || fp != beforeDBs[i] {
						t.Fatalf("live DB %s fingerprint changed during read-only check", dbName)
					}
				}
			}
			assertTreeUnchanged(t, f.home, beforeTree)
		})
	}

	run(t, "plain_mac", newUpgradeFixture, "legacy-plain", true)
	run(t, "fleet_control_plane", func(t *testing.T) *upgradeFixture { return newFleetUpgradeFixture(t, serviceplan.ControlPlane) }, "control-plane", true)
	run(t, "fleet_join", func(t *testing.T) *upgradeFixture { return newFleetUpgradeFixture(t, serviceplan.Join) }, "join", false)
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
			name:     "state_preflight_failed",
			wantCode: "state_preflight_failed",
			mutate: func(t *testing.T, f *upgradeFixture, _ releaseverify.StagedRelease) error {
				f.failure = "preflight-wefty-l1"
				return nil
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
// zero-install, zero-credential local command try-out showing both the
// unconfigured-production refusal report and a passing test-seam preflight
// report (in both human text and --json modes) with verified zero mutation.
func TestOwnerTryOutLocalSignedReleaseCheckReport(t *testing.T) {
	f := newUpgradeFixture(t)
	before := snapshotTree(t, f.home)

	// 1. Production unconfigured-trust try-out (human text): fails closed clearly.
	var prodOut bytes.Buffer
	err := executeReleaseCheckWithHost(t.Context(), f.host, "v0.2.0", globalOptions{}, &prodOut)
	if !errors.Is(err, releaseverify.ErrNoTrustedKeys) {
		t.Fatalf("expected ErrNoTrustedKeys in unconfigured production mode, got %v", err)
	}
	if !strings.Contains(prodOut.String(), "Production trust configured: false (source: unconfigured_production)") ||
		!strings.Contains(prodOut.String(), "Refusal [trust_not_configured]") {
		t.Fatalf("unexpected production refusal output:\n%s", prodOut.String())
	}
	t.Logf("--- Production unconfigured-trust refusal report ---\n%s", prodOut.String())

	// 2. Test-seam verification + full preflight try-out (human text + JSON): passes read-only.
	host := f.host
	opCopy := *host.upgrade
	opCopy.stageReleaseCheck = fakeReadOnlyStageSeam(t, "v0.2.0", nil, nil)
	host.upgrade = &opCopy

	var textOut bytes.Buffer
	if err := executeReleaseCheckWithHost(t.Context(), host, "v0.2.0", globalOptions{}, &textOut); err != nil {
		t.Fatalf("text check failed: %v", err)
	}
	if !strings.Contains(textOut.String(), "Signed release check (read_only_check): passed") ||
		!strings.Contains(textOut.String(), "Production trust configured: false (source: test_seam)") {
		t.Fatalf("unexpected text pass output:\n%s", textOut.String())
	}
	t.Logf("--- Test-seam read-only verification & preflight report ---\n%s", textOut.String())

	var jsonOut bytes.Buffer
	if err := executeReleaseCheckWithHost(t.Context(), host, "v0.2.0", globalOptions{jsonOutput: true}, &jsonOut); err != nil {
		t.Fatalf("json check failed: %v", err)
	}
	var decoded releaseCheckReport
	if err := json.Unmarshal(jsonOut.Bytes(), &decoded); err != nil {
		t.Fatalf("decode json report: %v\n%s", err, jsonOut.String())
	}
	if decoded.Status != "passed" || decoded.TrustConfigured || decoded.TrustSource != "test_seam" || !decoded.Checks.SkillsValidated {
		t.Fatalf("unexpected json report: %+v", decoded)
	}

	// Prove zero files, services, receipts, or databases changed across all three runs.
	assertTreeUnchanged(t, f.home, before)
}
