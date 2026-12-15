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

	"github.com/Derek-X-Wang/wefty/internal/agentinstall"
	"github.com/Derek-X-Wang/wefty/internal/connprofile"
	"github.com/Derek-X-Wang/wefty/internal/releaseverify"
	"github.com/Derek-X-Wang/wefty/internal/serviceplan"
	"github.com/Derek-X-Wang/wefty/l1"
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
		validLegacyDrain := &upgradeDrainReceipt{
			Home: f.home, Version: 1, NodeID: f.node.NodeID, Revision: 0,
			Reason: "", PreviousReason: "", RestoreClaims: false,
		}
		if err := writeUpgradeDrain(paths.config, validLegacyDrain); err != nil {
			t.Fatal(err)
		}
		drainBytes, err := os.ReadFile(drainPath)
		if err != nil {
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
			validLegacyDrain := &upgradeDrainReceipt{
				Home: f.home, Version: 1, NodeID: f.node.NodeID, Revision: 0,
				Reason: "", PreviousReason: "", RestoreClaims: false,
			}
			if err := writeUpgradeDrain(paths.config, validLegacyDrain); err != nil {
				t.Fatal(err)
			}
			drainBytes, err := os.ReadFile(drainPath)
			if err != nil {
				t.Fatal(err)
			}

			host := withUpgradeReleaseFlags(f.host, true, "v0.2.0", false)
			_, err = runUpgrade(t.Context(), host, false, io.Discard)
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
			script := "#!/bin/sh\nif [ \"$1\" = \"--profile-preflight\" ]; then\n  for a in \"$@\"; do\n    case \"$a\" in\n      --plain) echo \"profile-readable plain\"; exit 0;;\n      --role=*) echo \"profile-readable ${a#--role=}\"; exit 0;;\n    esac\n  done\nfi\necho " + version + "\n"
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
	validLegacyDrain := &upgradeDrainReceipt{
		Home: f.home, Version: 1, NodeID: f.node.NodeID, Revision: 0,
		Reason: "", PreviousReason: "", RestoreClaims: false,
	}
	if err := writeUpgradeDrain(paths.config, validLegacyDrain); err != nil {
		t.Fatal(err)
	}
	drainBytes, err := os.ReadFile(drainPath)
	if err != nil {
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

	if err := refreshPartialUpgradeReceipt(paths, map[string]string{}, "v0.4.0", false); err != nil {
		t.Fatalf("refreshPartialUpgradeReceipt failed: %v", err)
	}
	after := readSetupReceipt(t, f.home)
	if after.InstalledVersion != "" {
		t.Fatalf("refused rollback should clear InstalledVersion, got %q", after.InstalledVersion)
	}
	if after.AntiDowngradeFloor != "v0.4.0" {
		t.Fatalf("refused rollback must persist AntiDowngradeFloor at least as high as verified candidate v0.4.0, got %q", after.AntiDowngradeFloor)
	}
	if after.UpgradeSource {
		t.Fatal("release refused rollback must not set UpgradeSource=true")
	}

	// If prior floor (v0.4.0) is higher than candidate (v0.3.0), prior floor wins.
	if err := refreshPartialUpgradeReceipt(paths, map[string]string{}, "v0.3.0", false); err != nil {
		t.Fatalf("refreshPartialUpgradeReceipt lower candidate failed: %v", err)
	}
	afterLower := readSetupReceipt(t, f.home)
	if afterLower.AntiDowngradeFloor != "v0.4.0" {
		t.Fatalf("prior higher floor v0.4.0 must be preserved over lower candidate v0.3.0, got %q", afterLower.AntiDowngradeFloor)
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
	if gotReq.CurrentVersion != "" || gotReq.AntiDowngradeFloor != "v0.4.0" || gotReq.AllowDowngrade {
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

func TestPlainAndFleetSkillsAndPreflightCompleteBeforeMutations(t *testing.T) {
	t.Run("plain_nonrolling_profile_preflight_failure_leaves_stale_and_drain_untouched", func(t *testing.T) {
		f := newUpgradeFixture(t)
		f.commit = "v0.2.0"
		paths, _ := resolveSetupPaths(f.home)
		staleDir := filepath.Join(paths.data, ".upgrade-stale")
		if err := os.Mkdir(staleDir, 0o700); err != nil {
			t.Fatal(err)
		}
		drainPath := filepath.Join(paths.config, upgradeDrainFile)
		if err := writeUpgradeDrain(paths.config, &upgradeDrainReceipt{Home: f.home, Version: 1, NodeID: f.node.NodeID}); err != nil {
			t.Fatal(err)
		}
		drainBytes, err := os.ReadFile(drainPath)
		if err != nil {
			t.Fatal(err)
		}

		// Plain nonrolling (--rolling NOT set!) must run --profile-preflight --plain
		// and fail BEFORE stale cleanup or drain recovery.
		host := withUpgradeReleaseFlags(f.host, true, "v0.2.0", false)
		baseStage := fakeVerifiedStageCallback(t, "v0.2.0", nil)
		host.upgrade.stageRelease = func(ctx context.Context, req releaseverify.StageRequest) (releaseverify.StagedRelease, error) {
			staged, err := baseStage(ctx, req)
			if err != nil {
				return staged, err
			}
			badBin := "#!/bin/sh\nif [ \"$1\" = \"--profile-preflight\" ]; then exit 2; fi\necho v0.2.0\n"
			if err := os.WriteFile(filepath.Join(staged.BinariesDir, "wefty-agent"), []byte(badBin), 0o755); err != nil {
				return staged, err
			}
			return staged, nil
		}

		if _, err := runUpgrade(t.Context(), host, false, io.Discard); err == nil {
			t.Fatal("expected plain nonrolling profile preflight failure")
		}
		if _, err := os.Stat(staleDir); err != nil {
			t.Fatalf("plain nonrolling deleted .upgrade-stale on profile preflight failure: %v", err)
		}
		gotDrain, err := os.ReadFile(drainPath)
		if err != nil || !bytes.Equal(gotDrain, drainBytes) {
			t.Fatalf("plain nonrolling mutated drain receipt on profile preflight failure: err=%v", err)
		}
	})

	t.Run("plain_nonrolling_missing_skill_leaves_stale_and_drain_untouched", func(t *testing.T) {
		f := newUpgradeFixture(t)
		f.commit = "v0.2.0"
		paths, _ := resolveSetupPaths(f.home)
		staleDir := filepath.Join(paths.data, ".upgrade-stale")
		if err := os.Mkdir(staleDir, 0o700); err != nil {
			t.Fatal(err)
		}
		drainPath := filepath.Join(paths.config, upgradeDrainFile)
		if err := writeUpgradeDrain(paths.config, &upgradeDrainReceipt{Home: f.home, Version: 1, NodeID: f.node.NodeID}); err != nil {
			t.Fatal(err)
		}
		drainBytes, err := os.ReadFile(drainPath)
		if err != nil {
			t.Fatal(err)
		}

		host := withUpgradeReleaseFlags(f.host, true, "v0.2.0", false)
		baseStage := fakeVerifiedStageCallback(t, "v0.2.0", nil)
		host.upgrade.stageRelease = func(ctx context.Context, req releaseverify.StageRequest) (releaseverify.StagedRelease, error) {
			staged, err := baseStage(ctx, req)
			if err != nil {
				return staged, err
			}
			// Remove SKILL.md so skills validation fails after version + state preflight.
			if err := os.Remove(filepath.Join(staged.SkillsDir, "wefty", "SKILL.md")); err != nil {
				return staged, err
			}
			return staged, nil
		}

		if _, err := runUpgrade(t.Context(), host, false, io.Discard); err == nil {
			t.Fatal("expected missing skill validation error")
		}
		if _, err := os.Stat(staleDir); err != nil {
			t.Fatalf("plain nonrolling deleted .upgrade-stale before skill validation: %v", err)
		}
		gotDrain, err := os.ReadFile(drainPath)
		if err != nil || !bytes.Equal(gotDrain, drainBytes) {
			t.Fatalf("plain nonrolling mutated drain receipt before skill validation: err=%v", err)
		}
	})

	t.Run("plain_nonrolling_state_preflight_failure_leaves_stale_and_drain_untouched", func(t *testing.T) {
		f := newUpgradeFixture(t)
		f.commit = "v0.2.0"
		f.failure = "preflight-wefty-l1"
		paths, _ := resolveSetupPaths(f.home)
		staleDir := filepath.Join(paths.data, ".upgrade-stale")
		if err := os.Mkdir(staleDir, 0o700); err != nil {
			t.Fatal(err)
		}
		drainPath := filepath.Join(paths.config, upgradeDrainFile)
		if err := writeUpgradeDrain(paths.config, &upgradeDrainReceipt{Home: f.home, Version: 1, NodeID: f.node.NodeID}); err != nil {
			t.Fatal(err)
		}
		drainBytes, err := os.ReadFile(drainPath)
		if err != nil {
			t.Fatal(err)
		}

		host := withUpgradeReleaseFlags(f.host, true, "v0.2.0", false)
		host.upgrade.stageRelease = fakeVerifiedStageCallback(t, "v0.2.0", nil)
		if _, err := runUpgrade(t.Context(), host, false, io.Discard); err == nil {
			t.Fatal("expected state preflight failure")
		}
		if _, err := os.Stat(staleDir); err != nil {
			t.Fatalf("plain nonrolling deleted .upgrade-stale on state preflight failure: %v", err)
		}
		gotDrain, err := os.ReadFile(drainPath)
		if err != nil || !bytes.Equal(gotDrain, drainBytes) {
			t.Fatalf("plain nonrolling mutated drain receipt on state preflight failure: err=%v", err)
		}
	})

	t.Run("plain_rolling_profile_preflight_failure_leaves_stale_and_drain_untouched", func(t *testing.T) {
		f := newUpgradeFixture(t)
		f.commit = "v0.2.0"
		paths, _ := resolveSetupPaths(f.home)
		staleDir := filepath.Join(paths.data, ".upgrade-stale")
		if err := os.Mkdir(staleDir, 0o700); err != nil {
			t.Fatal(err)
		}
		drainPath := filepath.Join(paths.config, upgradeDrainFile)
		if err := writeUpgradeDrain(paths.config, &upgradeDrainReceipt{Home: f.home, Version: 1, NodeID: f.node.NodeID}); err != nil {
			t.Fatal(err)
		}
		drainBytes, err := os.ReadFile(drainPath)
		if err != nil {
			t.Fatal(err)
		}

		host := withUpgradeReleaseFlags(withUpgradeFlags(f.host, true, ""), true, "v0.2.0", false)
		baseStage := fakeVerifiedStageCallback(t, "v0.2.0", nil)
		host.upgrade.stageRelease = func(ctx context.Context, req releaseverify.StageRequest) (releaseverify.StagedRelease, error) {
			staged, err := baseStage(ctx, req)
			if err != nil {
				return staged, err
			}
			// Make wefty-agent fail --profile-preflight while still answering --version.
			badBin := "#!/bin/sh\nif [ \"$1\" = \"--profile-preflight\" ]; then exit 2; fi\necho v0.2.0\n"
			if err := os.WriteFile(filepath.Join(staged.BinariesDir, "wefty-agent"), []byte(badBin), 0o755); err != nil {
				return staged, err
			}
			return staged, nil
		}

		if _, err := runUpgrade(t.Context(), host, false, io.Discard); err == nil {
			t.Fatal("expected rolling profile preflight failure")
		}
		if _, err := os.Stat(staleDir); err != nil {
			t.Fatalf("plain rolling deleted .upgrade-stale on profile preflight failure: %v", err)
		}
		gotDrain, err := os.ReadFile(drainPath)
		if err != nil || !bytes.Equal(gotDrain, drainBytes) {
			t.Fatalf("plain rolling mutated drain receipt on profile preflight failure: err=%v", err)
		}
	})

	t.Run("fleet_missing_skill_leaves_conversion_stale_and_drain_untouched", func(t *testing.T) {
		f := newFleetUpgradeFixture(t, serviceplan.Join)
		f.commit = "v0.2.0"
		paths, _ := resolveSetupPaths(f.home)
		staleDir := filepath.Join(paths.data, ".upgrade-stale")
		if err := os.Mkdir(staleDir, 0o700); err != nil {
			t.Fatal(err)
		}
		convPath, convBytes := seedCompletedPlainConversion(t, f.home, paths)
		drainPath := filepath.Join(paths.config, upgradeDrainFile)
		if err := writeUpgradeDrain(paths.config, &upgradeDrainReceipt{Home: f.home, Version: 1, NodeID: f.node.NodeID}); err != nil {
			t.Fatal(err)
		}
		drainBytes, err := os.ReadFile(drainPath)
		if err != nil {
			t.Fatal(err)
		}

		host := withUpgradeReleaseFlags(f.host, true, "v0.2.0", false)
		baseStage := fakeVerifiedStageCallback(t, "v0.2.0", nil)
		host.upgrade.stageRelease = func(ctx context.Context, req releaseverify.StageRequest) (releaseverify.StagedRelease, error) {
			staged, err := baseStage(ctx, req)
			if err != nil {
				return staged, err
			}
			if err := os.Remove(filepath.Join(staged.SkillsDir, "wefty", "SKILL.md")); err != nil {
				return staged, err
			}
			return staged, nil
		}

		if _, err := runUpgrade(t.Context(), host, false, io.Discard); err == nil {
			t.Fatal("expected fleet missing skill error")
		}
		if _, err := os.Stat(staleDir); err != nil {
			t.Fatalf("fleet deleted .upgrade-stale on skill validation failure: %v", err)
		}
		gotConv, err := os.ReadFile(convPath)
		if err != nil || !bytes.Equal(gotConv, convBytes) {
			t.Fatalf("fleet retired conversion on skill validation failure: err=%v", err)
		}
		gotDrain, err := os.ReadFile(drainPath)
		if err != nil || !bytes.Equal(gotDrain, drainBytes) {
			t.Fatalf("fleet mutated drain receipt on skill validation failure: err=%v", err)
		}
	})
}

func TestSameVersionSignedRetryHandlesUnresolvedDrainReceipt(t *testing.T) {
	runCases := func(t *testing.T, name string, makeFixture func(t *testing.T) *upgradeFixture) {
		t.Run(name, func(t *testing.T) {
			f := makeFixture(t)
			f.commit = "v0.2.0"
			paths, _ := resolveSetupPaths(f.home)

			host := withUpgradeReleaseFlags(f.host, true, "v0.2.0", false)
			host.upgrade.stageRelease = fakeVerifiedStageCallback(t, "v0.2.0", nil)

			// First upgrade installs v0.2.0 cleanly so subsequent retry matches AlreadyAt binaries.
			if _, err := runUpgrade(t.Context(), host, false, io.Discard); err != nil {
				t.Fatalf("initial v0.2.0 upgrade failed: %v", err)
			}

			// 1. Corrupt/unreconcilable durable drain marker: must NOT claim AlreadyAt; must return error and preserve marker.
			drainPath := filepath.Join(paths.config, upgradeDrainFile)
			corruptDrain := []byte(`{"version":999,"corrupt":true}`)
			if err := os.WriteFile(drainPath, corruptDrain, 0o600); err != nil {
				t.Fatal(err)
			}
			rep, err := runUpgrade(t.Context(), host, false, io.Discard)
			if err == nil {
				t.Fatalf("same-version signed retry with corrupt drain marker must fail, got report=%+v", rep)
			}
			if rep.AlreadyAt {
				t.Fatalf("same-version signed retry must not claim AlreadyAt when drain recovery fails")
			}
			gotDrain, readErr := os.ReadFile(drainPath)
			if readErr != nil || !bytes.Equal(gotDrain, corruptDrain) {
				t.Fatalf("failed drain reconciliation must preserve recovery marker: err=%v", readErr)
			}

			// 2. Valid recoverable durable drain marker, but candidate verification fails (missing skill):
			// must fail BEFORE reconciling drain, preserving the drain marker.
			validDrain := &upgradeDrainReceipt{
				Home:           f.home,
				Version:        1,
				NodeID:         f.node.NodeID,
				Revision:       f.node.IntentRevision,
				Reason:         upgradeIntentPrefix + "interrupted",
				PreviousReason: "",
				RestoreClaims:  true,
			}
			f.node.ClaimsEnabled = false
			f.node.IntentReason = validDrain.Reason
			if err := writeUpgradeDrain(paths.config, validDrain); err != nil {
				t.Fatal(err)
			}
			badSkillHost := withUpgradeReleaseFlags(f.host, true, "v0.2.0", false)
			baseStage := fakeVerifiedStageCallback(t, "v0.2.0", nil)
			badSkillHost.upgrade.stageRelease = func(ctx context.Context, req releaseverify.StageRequest) (releaseverify.StagedRelease, error) {
				staged, err := baseStage(ctx, req)
				if err != nil {
					return staged, err
				}
				_ = os.Remove(filepath.Join(staged.SkillsDir, "wefty", "SKILL.md"))
				return staged, nil
			}
			if _, err := runUpgrade(t.Context(), badSkillHost, false, io.Discard); err == nil {
				t.Fatal("expected skill validation failure on same-version retry")
			}
			if _, err := os.Stat(drainPath); err != nil {
				t.Fatalf("drain marker must remain untouched when candidate verification fails: %v", err)
			}

			// 3. Valid recoverable durable drain marker + all verification passes:
			// reconciles drain ONLY after verification, removes marker, restores claims, and reports InterruptedDrainRecovered=true.
			repOK, err := runUpgrade(t.Context(), host, false, io.Discard)
			if err != nil {
				t.Fatalf("same-version signed retry with valid drain should reconcile after verification: %v", err)
			}
			if !repOK.InterruptedDrainRecovered || !repOK.AlreadyAt {
				t.Fatalf("expected InterruptedDrainRecovered=true and AlreadyAt=true after reconciliation, got %+v", repOK)
			}
			if _, err := os.Stat(drainPath); !os.IsNotExist(err) {
				t.Fatalf("reconciled drain receipt should be removed, err=%v", err)
			}
			if !f.node.ClaimsEnabled {
				t.Fatal("reconciled drain should have restored node claims")
			}
		})
	}

	runCases(t, "plain_nonrolling", newUpgradeFixture)
	runCases(t, "fleet_control_plane", func(t *testing.T) *upgradeFixture { return newFleetUpgradeFixture(t, serviceplan.ControlPlane) })
	runCases(t, "fleet_join", func(t *testing.T) *upgradeFixture { return newFleetUpgradeFixture(t, serviceplan.Join) })
}

func TestRollingRefusedRollbackFloorAndSignedVsSourceIdentity(t *testing.T) {
	t.Run("signed_rolling_refused_rollback_persists_candidate_floor_and_signed_identity", func(t *testing.T) {
		f := newUpgradeFixture(t)
		paths, _ := resolveSetupPaths(f.home)

		// Seed receipt at v0.2.0 (signed, UpgradeSource=false).
		receipt := readSetupReceipt(t, f.home)
		receipt.InstalledVersion = "v0.2.0"
		receipt.AntiDowngradeFloor = "v0.2.0"
		receipt.UpgradeSource = false
		raw, err := json.MarshalIndent(receipt, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(paths.config, setupManifestName), append(raw, '\n'), 0o600); err != nil {
			t.Fatal(err)
		}

		// Simulate destructive rolling rollback refusal where verified candidate v0.3.0 remains primary.
		r := &rollingUpgrade{
			op:      *f.operations,
			paths:   paths,
			profile: f.profile(t),
			receipt: upgradeRollingReceipt{
				Version:       1,
				OperationID:   "op-signed-refused",
				NodeID:        f.node.NodeID,
				Phase:         "candidate_promoted",
				SignedRelease: true,
				Candidate: agentinstall.Generation{
					ID:                     "gen-v030",
					Version:                "v0.3.0",
					CandidateBootSessionID: f.node.BootSessionID,
				},
			},
		}
		err = r.refuseDestructiveRollback(t.Context())
		if err == nil {
			t.Fatal("expected destructiveRollingRollbackError")
		}
		after := readSetupReceipt(t, f.home)
		if after.InstalledVersion != "" {
			t.Fatalf("refused rolling rollback should clear InstalledVersion, got %q", after.InstalledVersion)
		}
		if after.AntiDowngradeFloor != "v0.3.0" {
			t.Fatalf("refused rolling rollback must persist candidate floor v0.3.0, got %q", after.AntiDowngradeFloor)
		}
		if after.UpgradeSource {
			t.Fatal("signed rolling refused rollback must preserve UpgradeSource=false")
		}
	})

	t.Run("source_rolling_partial_receipt_preserves_upgrade_source_true", func(t *testing.T) {
		f := newUpgradeFixture(t)
		paths, _ := resolveSetupPaths(f.home)
		receipt := readSetupReceipt(t, f.home)
		receipt.InstalledVersion = "v0.2.0"
		receipt.UpgradeSource = false
		raw, err := json.MarshalIndent(receipt, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(paths.config, setupManifestName), append(raw, '\n'), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := refreshRollingPartialReceipt(paths, map[string]string{}, strings.Repeat("b", 40), true); err != nil {
			t.Fatalf("refreshRollingPartialReceipt(source) failed: %v", err)
		}
		after := readSetupReceipt(t, f.home)
		if !after.UpgradeSource {
			t.Fatal("source rolling partial receipt must retain UpgradeSource=true")
		}
		if after.AntiDowngradeFloor != "v0.2.0" {
			t.Fatalf("prior SemVer floor v0.2.0 should be preserved when candidate is commit SHA, got %q", after.AntiDowngradeFloor)
		}
	})

	t.Run("plain_and_fleet_refused_rollback_runtime_persists_candidate_floor", func(t *testing.T) {
		// Plain nonrolling: schema fingerprint mismatch during activation refuses rollback and persists candidate v0.3.0 floor.
		fPlain := newUpgradeFixture(t)
		fPlain.commit = "v0.3.0"
		fPlain.failure = "schema-l1"
		pathsPlain, _ := resolveSetupPaths(fPlain.home)
		rec := readSetupReceipt(t, fPlain.home)
		rec.InstalledVersion = "v0.2.0"
		rec.AntiDowngradeFloor = "v0.2.0"
		rec.UpgradeSource = false
		raw, _ := json.MarshalIndent(rec, "", "  ")
		_ = os.WriteFile(filepath.Join(pathsPlain.config, setupManifestName), append(raw, '\n'), 0o600)

		hostPlain := withUpgradeReleaseFlags(fPlain.host, true, "v0.3.0", false)
		hostPlain.upgrade.stageRelease = fakeVerifiedStageCallback(t, "v0.3.0", nil)
		// Force renewal failure + schema change so recoverUpgrade refuses rollback.
		origObserve := hostPlain.upgrade.observe
		hostPlain.upgrade.observe = func(ctx context.Context, p connprofile.Profile) (l1.Node, error) {
			if fPlain.restarted {
				_, _ = fPlain.databases[0].Exec("CREATE TABLE schema_changed_after_activation(id INTEGER)")
			}
			return origObserve(ctx, p)
		}
		if _, err := runUpgrade(t.Context(), hostPlain, false, io.Discard); err == nil {
			t.Fatal("expected plain activation failure + refused rollback")
		}
		afterPlain := readSetupReceipt(t, fPlain.home)
		if afterPlain.InstalledVersion != "" || afterPlain.AntiDowngradeFloor != "v0.3.0" || afterPlain.UpgradeSource {
			t.Fatalf("plain refused rollback receipt mismatch: installed=%q floor=%q upgradeSource=%v", afterPlain.InstalledVersion, afterPlain.AntiDowngradeFloor, afterPlain.UpgradeSource)
		}
	})
}

func TestSignedPathFailsClosedOnCorruptReceiptAndPreservesLegacyAndSource(t *testing.T) {
	badReceipts := []struct {
		name   string
		mutate func(t *testing.T, receiptPath string)
	}{
		{
			name: "missing_receipt",
			mutate: func(t *testing.T, p string) {
				if err := os.Remove(p); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name: "corrupt_json",
			mutate: func(t *testing.T, p string) {
				if err := os.WriteFile(p, []byte("{corrupt"), 0o600); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name: "wrong_schema_version",
			mutate: func(t *testing.T, p string) {
				if err := os.WriteFile(p, []byte(`{"version":2,"files":{}}`), 0o600); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name: "symlink_receipt",
			mutate: func(t *testing.T, p string) {
				target := p + ".real"
				if err := os.Rename(p, target); err != nil {
					t.Fatal(err)
				}
				if err := os.Symlink(target, p); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name: "corrupt_anti_downgrade_floor",
			mutate: func(t *testing.T, p string) {
				if err := os.WriteFile(p, []byte(`{"version":1,"anti_downgrade_floor":"not-a-tag","files":{}}`), 0o600); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name: "duplicate_exact_anti_downgrade_floor",
			mutate: func(t *testing.T, p string) {
				if err := os.WriteFile(p, []byte(`{"version":1,"anti_downgrade_floor":"v0.9.0","anti_downgrade_floor":"v0.1.0","files":{}}`), 0o600); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name: "case_folded_conflicting_anti_downgrade_floor",
			mutate: func(t *testing.T, p string) {
				if err := os.WriteFile(p, []byte(`{"version":1,"anti_downgrade_floor":"v0.9.0","Anti_Downgrade_Floor":"v0.1.0","files":{}}`), 0o600); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name: "duplicate_installed_version",
			mutate: func(t *testing.T, p string) {
				if err := os.WriteFile(p, []byte(`{"version":1,"installed_version":"v0.9.0","installed_version":"v0.1.0","files":{}}`), 0o600); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name: "unknown_conflicting_field",
			mutate: func(t *testing.T, p string) {
				if err := os.WriteFile(p, []byte(`{"version":1,"floor_override":"v0.1.0","files":{}}`), 0o600); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name: "unreadable_permissions",
			mutate: func(t *testing.T, p string) {
				if err := os.Chmod(p, 0o000); err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = os.Chmod(p, 0o600) })
			},
		},
	}

	for _, tc := range badReceipts {
		t.Run("plain_"+tc.name, func(t *testing.T) {
			f := newUpgradeFixture(t)
			paths, _ := resolveSetupPaths(f.home)
			tc.mutate(t, filepath.Join(paths.config, setupManifestName))

			stagedCalled := false
			host := withUpgradeReleaseFlags(f.host, true, "v0.2.0", false)
			host.upgrade.stageRelease = func(ctx context.Context, req releaseverify.StageRequest) (releaseverify.StagedRelease, error) {
				stagedCalled = true
				return releaseverify.StagedRelease{}, errors.New("should not be reached")
			}
			if _, err := runUpgrade(t.Context(), host, false, io.Discard); err == nil {
				t.Fatalf("signed plain upgrade must fail closed on %s", tc.name)
			}
			if stagedCalled {
				t.Fatalf("signed plain upgrade must fail before staging on %s", tc.name)
			}
		})
	}

	t.Run("fleet_symlink_receipt_fails_closed", func(t *testing.T) {
		f := newFleetUpgradeFixture(t, serviceplan.ControlPlane)
		paths, _ := resolveSetupPaths(f.home)
		p := filepath.Join(paths.config, setupManifestName)
		target := p + ".real"
		if err := os.Rename(p, target); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(target, p); err != nil {
			t.Fatal(err)
		}
		host := withUpgradeReleaseFlags(f.host, true, "v0.2.0", false)
		host.upgrade.stageRelease = fakeVerifiedStageCallback(t, "v0.2.0", nil)
		if _, err := runUpgrade(t.Context(), host, false, io.Discard); err == nil {
			t.Fatal("signed fleet upgrade must fail closed on symlinked receipt")
		}
	})

	t.Run("valid_legacy_v1_receipt_with_omitted_fields_succeeds", func(t *testing.T) {
		f := newUpgradeFixture(t)
		f.commit = "v0.2.0"
		paths, _ := resolveSetupPaths(f.home)
		// Legacy v1 receipt omitting installed_version and anti_downgrade_floor.
		legacy := []byte("{\"version\":1,\"files\":{}}\n")
		if err := os.WriteFile(filepath.Join(paths.config, setupManifestName), legacy, 0o600); err != nil {
			t.Fatal(err)
		}
		var gotReq releaseverify.StageRequest
		host := withUpgradeReleaseFlags(f.host, true, "v0.2.0", false)
		host.upgrade.stageRelease = fakeVerifiedStageCallback(t, "v0.2.0", &gotReq)
		rep, err := runUpgrade(t.Context(), host, false, io.Discard)
		if err != nil {
			t.Fatalf("valid legacy v1 receipt with omitted fields must succeed: %v", err)
		}
		if rep.Version != "v0.2.0" || gotReq.CurrentVersion != "" || gotReq.AntiDowngradeFloor != "" {
			t.Fatalf("unexpected legacy receipt upgrade result: rep=%+v req=%+v", rep, gotReq)
		}
	})

	t.Run("existing_source_path_preserved_when_receipt_missing", func(t *testing.T) {
		f := newUpgradeFixture(t)
		paths, _ := resolveSetupPaths(f.home)
		if err := os.Remove(filepath.Join(paths.config, setupManifestName)); err != nil {
			t.Fatal(err)
		}
		rep, err := runUpgrade(t.Context(), f.host, false, io.Discard)
		if err != nil {
			t.Fatalf("existing source upgrade behavior must remain unchanged when receipt is absent: %v", err)
		}
		if rep.Version != f.commit {
			t.Fatalf("source upgrade version = %q, want %q", rep.Version, f.commit)
		}
	})
}

func TestInterruptedSignedAttemptDurablyRetainsFloorBeforeActivationAndEnforcesOnRetry(t *testing.T) {
	runInterruption := func(t *testing.T, name string, makeFixture func(t *testing.T) *upgradeFixture) {
		t.Run(name, func(t *testing.T) {
			f := makeFixture(t)
			paths, _ := resolveSetupPaths(f.home)

			// Seed installed v0.2.0 receipt (floor v0.2.0).
			rec := readSetupReceipt(t, f.home)
			rec.InstalledVersion = "v0.2.0"
			rec.AntiDowngradeFloor = "v0.2.0"
			rec.UpgradeSource = false
			raw, err := json.MarshalIndent(rec, "", "  ")
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(paths.config, setupManifestName), append(raw, '\n'), 0o600); err != nil {
				t.Fatal(err)
			}

			// 1. Start signed upgrade to v0.3.0; inspect upgrade-drain.json at writeDrain
			// (BEFORE any live binary/plist/service write!) and verify signed_release=true
			// and candidate_floor="v0.3.0" are durably written while setup-files.json still
			// holds old v0.2.0 (no premature live receipt mutation).
			var persistedDrain *upgradeDrainReceipt
			f.commit = "v0.3.0"
			host := withUpgradeReleaseFlags(f.host, true, "v0.3.0", false)
			host.upgrade.stageRelease = fakeVerifiedStageCallback(t, "v0.3.0", nil)
			host.upgrade.writeDrain = func(ctx context.Context, config string, r *upgradeDrainReceipt) error {
				if err := writeUpgradeDrain(config, r); err != nil {
					return err
				}
				copied := *r
				persistedDrain = &copied
				// Live install receipt must still hold old v0.2.0 before activation writes begin.
				liveReceipt := readSetupReceipt(t, f.home)
				if liveReceipt.InstalledVersion != "v0.2.0" || liveReceipt.AntiDowngradeFloor != "v0.2.0" {
					t.Fatalf("live setup-files.json mutated prematurely before activation: %+v", liveReceipt)
				}
				// Simulate process interruption right after durable drain record write.
				return errors.New("simulated process interruption after drain record write")
			}
			if _, err := runUpgrade(t.Context(), host, false, io.Discard); err == nil {
				t.Fatal("expected simulated interruption error")
			}
			if persistedDrain == nil || !persistedDrain.SignedRelease || persistedDrain.CandidateFloor != "v0.3.0" {
				t.Fatalf("drain recovery record must durably retain signed_release=true and candidate_floor=v0.3.0 before activation, got %+v", persistedDrain)
			}
			// Simulate process death leaving upgrade-drain.json on disk (in case cleanup removed it on writeDrain error).
			if err := writeUpgradeDrain(paths.config, persistedDrain); err != nil {
				t.Fatal(err)
			}

			// 2. Retry with older v0.2.0: must read upgrade-drain.json BEFORE evaluating candidate,
			// raise effective AntiDowngradeFloor to v0.3.0, and fail closed with ErrDowngradeRefused
			// while preserving upgrade-drain.json untouched.
			var gotReq releaseverify.StageRequest
			retryOld := withUpgradeReleaseFlags(f.host, true, "v0.2.0", false)
			retryOld.upgrade.stageRelease = func(_ context.Context, req releaseverify.StageRequest) (releaseverify.StagedRelease, error) {
				gotReq = req
				return releaseverify.StagedRelease{}, releaseverify.ErrDowngradeRefused
			}
			_, err = runUpgrade(t.Context(), retryOld, false, io.Discard)
			if !errors.Is(err, releaseverify.ErrDowngradeRefused) {
				t.Fatalf("expected ErrDowngradeRefused on downgrade retry after interrupted v0.3.0, got %v", err)
			}
			if gotReq.AntiDowngradeFloor != "v0.3.0" {
				t.Fatalf("retry must evaluate candidate against recovery floor v0.3.0 (not stale receipt v0.2.0), got %q", gotReq.AntiDowngradeFloor)
			}
			drainAfterRefusal, err := readUpgradeDrain(paths.config)
			if err != nil || drainAfterRefusal.CandidateFloor != "v0.3.0" {
				t.Fatalf("upgrade-drain.json must be preserved on downgrade refusal, got %+v err=%v", drainAfterRefusal, err)
			}

			// 3. Signed drain record missing candidate_floor or with duplicate JSON keys must fail closed BEFORE staging.
			drainPath := filepath.Join(paths.config, upgradeDrainFile)
			badDrains := []string{
				`{"home":"` + f.home + `","version":1,"node_id":"` + f.node.NodeID + `","intent_revision":0,"signed_release":true}`,
				`{"home":"` + f.home + `","version":1,"node_id":"` + f.node.NodeID + `","intent_revision":0,"signed_release":true,"candidate_floor":"v0.9.0","candidate_floor":"v0.1.0"}`,
			}
			for _, bad := range badDrains {
				if err := os.WriteFile(drainPath, []byte(bad), 0o600); err != nil {
					t.Fatal(err)
				}
				stagedCalled := false
				retryBad := withUpgradeReleaseFlags(f.host, true, "v0.3.0", false)
				retryBad.upgrade.stageRelease = func(_ context.Context, _ releaseverify.StageRequest) (releaseverify.StagedRelease, error) {
					stagedCalled = true
					return releaseverify.StagedRelease{}, errors.New("should not stage")
				}
				if _, err := runUpgrade(t.Context(), retryBad, false, io.Discard); err == nil {
					t.Fatalf("corrupt/missing-floor signed drain record %s must fail closed", bad)
				}
				if stagedCalled {
					t.Fatalf("corrupt/missing-floor signed drain record %s must fail before staging", bad)
				}
			}

			// 4. Restore valid interrupted v0.3.0 drain record and retry v0.3.0:
			// succeeds after full verification, promotes v0.3.0 floor before deleting drain, and completes cleanly.
			persistedDrain.RestoreClaims = false
			if err := writeUpgradeDrain(paths.config, persistedDrain); err != nil {
				t.Fatal(err)
			}
			retryGood := withUpgradeReleaseFlags(f.host, true, "v0.3.0", false)
			retryGood.upgrade.stageRelease = fakeVerifiedStageCallback(t, "v0.3.0", nil)
			rep, err := runUpgrade(t.Context(), retryGood, false, io.Discard)
			if err != nil {
				t.Fatalf("valid v0.3.0 retry after interruption failed: %v", err)
			}
			if !rep.InterruptedDrainRecovered || rep.Version != "v0.3.0" {
				t.Fatalf("unexpected retry report: %+v", rep)
			}
			finalReceipt := readSetupReceipt(t, f.home)
			if finalReceipt.InstalledVersion != "v0.3.0" || finalReceipt.AntiDowngradeFloor != "v0.3.0" || finalReceipt.UpgradeSource {
				t.Fatalf("unexpected final receipt after interrupted retry: %+v", finalReceipt)
			}
		})
	}

	runInterruption(t, "plain_nonrolling", newUpgradeFixture)
	runInterruption(t, "fleet_control_plane", func(t *testing.T) *upgradeFixture { return newFleetUpgradeFixture(t, serviceplan.ControlPlane) })
	runInterruption(t, "fleet_join", func(t *testing.T) *upgradeFixture { return newFleetUpgradeFixture(t, serviceplan.Join) })

	t.Run("rolling_interrupted_signed_attempt_fails_closed_before_staging", func(t *testing.T) {
		f := newUpgradeFixture(t)
		paths, _ := resolveSetupPaths(f.home)
		interrupted := &upgradeRollingReceipt{
			Version:        1,
			OperationID:    "op-rolling-interrupted",
			NodeID:         f.node.NodeID,
			Phase:          "candidate_staging",
			SignedRelease:  true,
			CandidateFloor: "v0.3.0",
			Candidate:      agentinstall.Generation{ID: "gen-1", Version: "v0.3.0"},
		}
		if err := writeUpgradeRolling(paths, interrupted, interrupted.Phase); err != nil {
			t.Fatal(err)
		}
		stagedCalled := false
		host := withUpgradeReleaseFlags(f.host, true, "v0.2.0", false)
		host.upgrade.stageRelease = func(_ context.Context, _ releaseverify.StageRequest) (releaseverify.StagedRelease, error) {
			stagedCalled = true
			return releaseverify.StagedRelease{}, errors.New("should not stage")
		}
		if _, err := runUpgrade(t.Context(), host, false, io.Discard); err == nil {
			t.Fatal("unresolved rolling receipt must fail closed on signed retry")
		}
		if stagedCalled {
			t.Fatal("unresolved rolling receipt must fail closed before staging candidate")
		}
	})
}
