package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/Derek-X-Wang/wefty/internal/connprofile"
	"github.com/Derek-X-Wang/wefty/internal/releaseverify"
	"github.com/Derek-X-Wang/wefty/internal/serviceplan"
)

func TestExecuteUpgradeReleaseFlagValidation(t *testing.T) {
	var out, errBuf bytes.Buffer
	cases := []struct {
		name string
		args []string
		want string
	}{
		{
			name: "version_conflicts_with_commit",
			args: []string{"--version", "v0.2.0", "--commit", strings.Repeat("a", 40)},
			want: "cannot be combined with --commit",
		},
		{
			name: "release_conflicts_with_commit",
			args: []string{"--release", "--commit", strings.Repeat("a", 40)},
			want: "cannot be combined with --commit",
		},
		{
			name: "allow_downgrade_requires_release",
			args: []string{"--allow-downgrade"},
			want: "--allow-downgrade requires --release or --version",
		},
		{
			name: "invalid_version_tag",
			args: []string{"--version", "not-a-semver"},
			want: "not a valid release tag",
		},
		{
			name: "overflow_version_tag",
			args: []string{"--version", "v99999999999999999999999999.0.0"},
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

func TestExplicitReleaseUpgradeFailClosedNoPrematureWritesNoSourceFallback(t *testing.T) {
	// Production rollout guard must stay inactive with empty trust keys.
	if releaseverify.DefaultToSignedReleases || releaseverify.SignedReleasesActive() || len(releaseverify.TrustedKeys) != 0 {
		t.Fatalf("expected inactive pre-activation release defaults, got default=%v active=%v keys=%d",
			releaseverify.DefaultToSignedReleases, releaseverify.SignedReleasesActive(), len(releaseverify.TrustedKeys))
	}

	t.Run("plain_mac_fail_closed", func(t *testing.T) {
		f := newUpgradeFixture(t)
		paths, _ := resolveSetupPaths(f.home)

		staleDir := filepath.Join(paths.data, ".upgrade-stale")
		if err := os.Mkdir(staleDir, 0o700); err != nil {
			t.Fatal(err)
		}
		drainPath := filepath.Join(paths.config, upgradeDrainFile)
		drainBytes := []byte(`{"version":1,"operation_id":"op-1"}`)
		if err := os.WriteFile(drainPath, drainBytes, 0o600); err != nil {
			t.Fatal(err)
		}
		receiptBefore, err := os.ReadFile(filepath.Join(paths.config, setupManifestName))
		if err != nil {
			t.Fatal(err)
		}

		// Explicitly request --release with default stageRelease (nil -> releaseverify.DefaultClient()).
		host := withUpgradeReleaseFlags(f.host, true, "v0.2.0", false)
		_, err = runUpgrade(t.Context(), host, false, io.Discard)
		if !errors.Is(err, releaseverify.ErrNoTrustedKeys) {
			t.Fatalf("expected ErrNoTrustedKeys, got %v", err)
		}
		if slices.Contains(f.events, "build") {
			t.Fatal("failed signed release must never fall back to source build")
		}
		if _, statErr := os.Stat(staleDir); statErr != nil {
			t.Fatalf("stale .upgrade-stale dir must not be deleted before verification: %v", statErr)
		}
		gotDrain, err := os.ReadFile(drainPath)
		if err != nil || !bytes.Equal(gotDrain, drainBytes) {
			t.Fatalf("drain receipt must not be mutated before verification: got=%q err=%v", gotDrain, err)
		}
		receiptAfter, err := os.ReadFile(filepath.Join(paths.config, setupManifestName))
		if err != nil || !bytes.Equal(receiptAfter, receiptBefore) {
			t.Fatalf("setup-files.json mutated on failed verification: err=%v", err)
		}
		// Only .upgrade-stale should remain among .upgrade-* dirs (our temp scratch was cleaned up).
		entries, err := os.ReadDir(paths.data)
		if err != nil {
			t.Fatal(err)
		}
		var upgradeDirs []string
		for _, e := range entries {
			if strings.HasPrefix(e.Name(), ".upgrade-") {
				upgradeDirs = append(upgradeDirs, e.Name())
			}
		}
		if !slices.Equal(upgradeDirs, []string{".upgrade-stale"}) {
			t.Fatalf("unexpected .upgrade-* dirs after failed release staging: %v", upgradeDirs)
		}
	})

	for _, role := range []serviceplan.Role{serviceplan.ControlPlane, serviceplan.Join} {
		t.Run("fleet_"+string(role)+"_fail_closed", func(t *testing.T) {
			f := newFleetUpgradeFixture(t, role)
			paths, _ := resolveSetupPaths(f.home)

			staleDir := filepath.Join(paths.data, ".upgrade-stale")
			if err := os.Mkdir(staleDir, 0o700); err != nil {
				t.Fatal(err)
			}
			// Write an authentic completed plain-conversion record (for join); verification
			// failure must NOT retire it.
			var convPath string
			var convBytes []byte
			if role == serviceplan.Join {
				convPath, convBytes = seedCompletedPlainConversion(t, f.home, paths)
			}
			drainPath := filepath.Join(paths.config, upgradeDrainFile)
			drainBytes := []byte(`{"version":1,"operation_id":"op-fleet"}`)
			if err := os.WriteFile(drainPath, drainBytes, 0o600); err != nil {
				t.Fatal(err)
			}

			host := withUpgradeReleaseFlags(f.host, true, "v0.2.0", false)
			_, err := runUpgrade(t.Context(), host, false, io.Discard)
			if !errors.Is(err, releaseverify.ErrNoTrustedKeys) {
				t.Fatalf("expected ErrNoTrustedKeys for fleet %s, got %v", role, err)
			}
			if slices.Contains(f.events, "build") {
				t.Fatal("failed signed release must never fall back to source build")
			}
			if convPath != "" {
				gotConv, err := os.ReadFile(convPath)
				if err != nil || !bytes.Equal(gotConv, convBytes) {
					t.Fatalf("plain conversion record must NOT be retired before verification: err=%v", err)
				}
			}
			if _, statErr := os.Stat(staleDir); statErr != nil {
				t.Fatalf("stale .upgrade-stale dir must NOT be deleted before verification: %v", statErr)
			}
			gotDrain, err := os.ReadFile(drainPath)
			if err != nil || !bytes.Equal(gotDrain, drainBytes) {
				t.Fatalf("drain receipt must NOT be mutated before verification: err=%v", err)
			}
		})
	}
}

func TestBareUpgradePreservesSourcePathWithEmptyTrustKeys(t *testing.T) {
	f := newUpgradeFixture(t)
	report, err := runUpgrade(t.Context(), f.host, false, io.Discard)
	if err != nil {
		t.Fatalf("bare source upgrade must remain usable with empty TrustedKeys: %v", err)
	}
	if report.Version != f.commit {
		t.Fatalf("bare source upgrade version = %q, want %q", report.Version, f.commit)
	}
}

func fakeVerifiedStageCallback(t *testing.T, version string, seenReq *releaseverify.StageRequest) func(context.Context, releaseverify.StageRequest) (releaseverify.StagedRelease, error) {
	t.Helper()
	return func(_ context.Context, req releaseverify.StageRequest) (releaseverify.StagedRelease, error) {
		if seenReq != nil {
			*seenReq = req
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
			script := "#!/bin/sh\nif [ \"$1\" = \"--profile-preflight\" ]; then\n  for a in \"$@\"; do\n    case \"$a\" in\n      --role=*) echo \"profile-readable ${a#--role=}\"; exit 0;;\n    esac\n  done\nfi\necho " + version + "\n"
			if err := os.WriteFile(filepath.Join(binDir, name), []byte(script), 0o755); err != nil {
				return releaseverify.StagedRelease{}, err
			}
		}
		if err := os.WriteFile(filepath.Join(skillsDir, "wefty", "SKILL.md"), []byte("# upgraded release skill "+version+"\n"), 0o644); err != nil {
			return releaseverify.StagedRelease{}, err
		}
		return releaseverify.StagedRelease{
			Verified: releaseverify.VerifiedManifest{
				Manifest: releaseverify.Manifest{
					Tag:     version,
					Version: version,
				},
			},
			Role:        req.Role,
			StageDir:    req.StageDir,
			BinariesDir: binDir,
			SkillsDir:   skillsDir,
		}, nil
	}
}

func TestExplicitReleaseUpgradeEndToEndAndRoleIsolation(t *testing.T) {
	t.Run("plain_mac_verified_release", func(t *testing.T) {
		f := newUpgradeFixture(t)
		f.commit = "v0.2.0"
		paths, _ := resolveSetupPaths(f.home)
		staleDir := filepath.Join(paths.data, ".upgrade-stale")
		if err := os.Mkdir(staleDir, 0o700); err != nil {
			t.Fatal(err)
		}

		var gotReq releaseverify.StageRequest
		host := withUpgradeReleaseFlags(f.host, true, "v0.2.0", false)
		host.upgrade.stageRelease = fakeVerifiedStageCallback(t, "v0.2.0", &gotReq)

		report, err := runUpgrade(t.Context(), host, false, io.Discard)
		if err != nil {
			t.Fatalf("plain verified release upgrade failed: %v", err)
		}
		if report.Version != "v0.2.0" || report.AlreadyAt {
			t.Fatalf("unexpected report: %+v", report)
		}
		if gotReq.Role != "legacy-plain" || gotReq.Tag != "v0.2.0" {
			t.Fatalf("unexpected stage request: %+v", gotReq)
		}
		if slices.Contains(f.events, "build") {
			t.Fatal("release upgrade must not invoke git/go source build")
		}
		if _, err := os.Stat(staleDir); !os.IsNotExist(err) {
			t.Fatalf("stale .upgrade-stale should be cleaned after verified preflight, err=%v", err)
		}
		receipt := readSetupReceipt(t, f.home)
		if receipt.InstalledVersion != "v0.2.0" || receipt.AntiDowngradeFloor != "v0.2.0" {
			t.Fatalf("unexpected receipt versions: installed=%q floor=%q", receipt.InstalledVersion, receipt.AntiDowngradeFloor)
		}
		if receipt.UpgradeSource {
			t.Fatal("release upgrade must not mark upgrade_source=true when no git source was fetched")
		}

		// Second run at the same verified version short-circuits cleanly with AlreadyAt=true.
		report2, err := runUpgrade(t.Context(), host, false, io.Discard)
		if err != nil || !report2.AlreadyAt || report2.Version != "v0.2.0" {
			t.Fatalf("expected AlreadyAt=true on repeat release upgrade, got report=%+v err=%v", report2, err)
		}
	})

	for _, role := range []serviceplan.Role{serviceplan.ControlPlane, serviceplan.Join} {
		t.Run("fleet_"+string(role)+"_verified_release", func(t *testing.T) {
			f := newFleetUpgradeFixture(t, role)
			f.commit = "v0.2.0"
			paths, _ := resolveSetupPaths(f.home)
			staleDir := filepath.Join(paths.data, ".upgrade-stale")
			if err := os.Mkdir(staleDir, 0o700); err != nil {
				t.Fatal(err)
			}

			var convPath string
			if role == serviceplan.Join {
				convPath, _ = seedCompletedPlainConversion(t, f.home, paths)
			}

			var gotReq releaseverify.StageRequest
			host := withUpgradeReleaseFlags(f.host, true, "v0.2.0", false)
			host.upgrade.stageRelease = fakeVerifiedStageCallback(t, "v0.2.0", &gotReq)

			report, err := runUpgrade(t.Context(), host, false, io.Discard)
			if err != nil {
				t.Fatalf("fleet %s verified release upgrade failed: %v", role, err)
			}
			if convPath != "" {
				if _, err := os.Stat(convPath); !os.IsNotExist(err) {
					t.Fatalf("completed plain conversion should be retired after verified preflight, err=%v", err)
				}
			}
			if report.Version != "v0.2.0" {
				t.Fatalf("fleet %s version = %q, want v0.2.0", role, report.Version)
			}
			if gotReq.Role != string(role) {
				t.Fatalf("stage request role = %q, want %q", gotReq.Role, role)
			}
			if slices.Contains(f.events, "build") {
				t.Fatal("release upgrade must not invoke source build")
			}
			if _, err := os.Stat(staleDir); !os.IsNotExist(err) {
				t.Fatalf("stale .upgrade-stale should be cleaned after verified preflight, err=%v", err)
			}
			receipt := readSetupReceipt(t, f.home)
			if receipt.InstalledVersion != "v0.2.0" || receipt.AntiDowngradeFloor != "v0.2.0" {
				t.Fatalf("unexpected fleet receipt: installed=%q floor=%q", receipt.InstalledVersion, receipt.AntiDowngradeFloor)
			}
			if receipt.UpgradeSource {
				t.Fatal("fleet release upgrade must not mark upgrade_source=true")
			}
			if role == serviceplan.Join {
				// Confirm join upgrade only updated wefty and wefty-agent, never wefty-l1/wefty-l3.
				for _, keptOld := range []string{"wefty-l1", "wefty-l3"} {
					gotBin, err := os.ReadFile(filepath.Join(paths.bin, keptOld))
					if err == nil && bytes.Contains(gotBin, []byte("v0.2.0")) {
						t.Fatalf("join upgrade must never install %s", keptOld)
					}
				}
			}
		})
	}
}

func seedCompletedPlainConversion(t *testing.T, home string, paths setupPaths) (string, []byte) {
	t.Helper()
	profile, receipt, err := readFleetUpgradeInstall(paths, serviceplan.Join)
	if err != nil {
		t.Fatalf("readFleetUpgradeInstall: %v", err)
	}
	plainProf := connprofile.Profile{
		Version:       profile.Version,
		Fabric:        "plain",
		PlainFabricID: "plain-converted",
		L1Address:     "127.0.0.1:4101",
		L3Address:     "127.0.0.1:4103",
		Identities:    profile.Identities,
	}
	if err := plainProf.Validate(); err != nil {
		t.Fatalf("seed plain profile invalid: %v", err)
	}
	history := &plainHistory{
		Directory:    filepath.Join(paths.data, plainHistoryFolder, profile.Identities.Node),
		ReadOnly:     true,
		NeverRestore: true,
	}
	receipt.History = history
	receiptRaw, err := json.MarshalIndent(receipt, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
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
	convRaw, err := json.MarshalIndent(conv, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	convPath := filepath.Join(paths.config, plainConversionName)
	if err := os.WriteFile(convPath, append(convRaw, '\n'), 0o600); err != nil {
		t.Fatal(err)
	}
	// Sanity-check that our fixture is recognized as a real completed conversion.
	if err := checkPlainConversionReadyForUpgrade(paths); err != nil {
		t.Fatalf("seeded conversion should be ready for retirement, got %v", err)
	}
	return convPath, append(convRaw, '\n')
}

func TestExplicitReleaseUpgradePreflightFailureLeavesStateUntouched(t *testing.T) {
	f := newFleetUpgradeFixture(t, serviceplan.ControlPlane)
	f.commit = "v0.2.0"
	f.failure = "preflight-wefty-l1"
	paths, _ := resolveSetupPaths(f.home)

	staleDir := filepath.Join(paths.data, ".upgrade-stale")
	if err := os.Mkdir(staleDir, 0o700); err != nil {
		t.Fatal(err)
	}
	drainPath := filepath.Join(paths.config, upgradeDrainFile)
	drainBytes := []byte(`{"version":1,"operation_id":"op-preflight"}`)
	if err := os.WriteFile(drainPath, drainBytes, 0o600); err != nil {
		t.Fatal(err)
	}

	host := withUpgradeReleaseFlags(f.host, true, "v0.2.0", false)
	host.upgrade.stageRelease = fakeVerifiedStageCallback(t, "v0.2.0", nil)

	if _, err := runUpgrade(t.Context(), host, false, io.Discard); err == nil {
		t.Fatal("expected state preflight failure")
	}
	if _, err := os.Stat(staleDir); err != nil {
		t.Fatalf("stale .upgrade-stale must remain untouched on preflight failure: %v", err)
	}
	gotDrain, err := os.ReadFile(drainPath)
	if err != nil || !bytes.Equal(gotDrain, drainBytes) {
		t.Fatalf("drain receipt must remain untouched on preflight failure: err=%v", err)
	}
}

func TestRefusedRollbackPreservesAntiDowngradeFloor(t *testing.T) {
	f := newUpgradeFixture(t)
	paths, _ := resolveSetupPaths(f.home)

	receiptPath := filepath.Join(paths.config, setupManifestName)
	receipt := readSetupReceipt(t, f.home)
	receipt.InstalledVersion = "v0.3.0"
	receipt.UpgradeSource = false
	raw, err := json.MarshalIndent(receipt, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(receiptPath, append(raw, '\n'), 0o600); err != nil {
		t.Fatal(err)
	}

	if err := refreshPartialUpgradeReceipt(paths, map[string]string{}, false); err != nil {
		t.Fatalf("refreshPartialUpgradeReceipt failed: %v", err)
	}
	after := readSetupReceipt(t, f.home)
	if after.InstalledVersion != "" {
		t.Fatalf("refused rollback should clear InstalledVersion, got %q", after.InstalledVersion)
	}
	if after.AntiDowngradeFloor != "v0.3.0" {
		t.Fatalf("refused rollback must preserve AntiDowngradeFloor=v0.3.0, got %q", after.AntiDowngradeFloor)
	}
	if after.UpgradeSource {
		t.Fatal("release refused rollback must not set UpgradeSource=true")
	}

	// Verify stageReleaseUpgrade forwards the preserved floor even though InstalledVersion is empty.
	var gotReq releaseverify.StageRequest
	host := withUpgradeReleaseFlags(f.host, true, "v0.2.0", false)
	host.upgrade.stageRelease = func(_ context.Context, req releaseverify.StageRequest) (releaseverify.StagedRelease, error) {
		gotReq = req
		return releaseverify.StagedRelease{}, releaseverify.ErrDowngradeRefused
	}
	_, err = runUpgrade(t.Context(), host, false, io.Discard)
	if !errors.Is(err, releaseverify.ErrDowngradeRefused) {
		t.Fatalf("expected ErrDowngradeRefused, got %v", err)
	}
	if gotReq.CurrentVersion != "" || gotReq.AntiDowngradeFloor != "v0.3.0" || gotReq.AllowDowngrade {
		t.Fatalf("unexpected stage request after refused rollback: %+v", gotReq)
	}

	// Verify monotonic vs explicit downgrade floor helpers.
	if got := nextAntiDowngradeFloor("v0.3.0", "v0.4.0", false); got != "v0.4.0" {
		t.Fatalf("normal upgrade floor = %q, want v0.4.0", got)
	}
	if got := nextAntiDowngradeFloor("v0.3.0", "v0.2.0", true); got != "v0.2.0" {
		t.Fatalf("explicit downgrade floor = %q, want v0.2.0", got)
	}
}
