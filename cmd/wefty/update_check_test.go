package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/Derek-X-Wang/wefty/internal/releaseverify"
	"github.com/Derek-X-Wang/wefty/internal/serviceplan"
	"github.com/Derek-X-Wang/wefty/l1"
)

func TestUpgradeCheckStatesAndOfflineAdvisory(t *testing.T) {
	f := newUpgradeFixture(t)
	paths, _ := resolveSetupPaths(f.home)
	setInstalled := func(v string) {
		receiptPath := filepath.Join(paths.config, setupManifestName)
		var m setupManifest
		b, _ := os.ReadFile(receiptPath)
		_ = json.Unmarshal(b, &m)
		m.InstalledVersion = v
		b, _ = json.Marshal(m)
		if err := os.WriteFile(receiptPath, b, 0o600); err != nil {
			t.Fatal(err)
		}
	}

	rf := newReleaseFixtureServer(t)
	rf.latestTag = "v0.2.0"
	rf.publishRelease(t, "v0.2.0", f.host.goos, runtime.GOARCH, "", "skill\n", nil)
	f.host.upgrade = &upgradeHost{releaseClient: rf.clientFor(f.host.goos, runtime.GOARCH)}

	// 1. Update available (v0.1.0 -> v0.2.0).
	setInstalled("v0.1.0")
	var out bytes.Buffer
	if err := executeUpgradeCheck(t.Context(), f.host, globalOptions{jsonOutput: true}, &out); err != nil {
		t.Fatal(err)
	}
	var doc struct {
		UpdateCheck updateCheckResult `json:"update_check"`
	}
	if err := json.Unmarshal(out.Bytes(), &doc); err != nil {
		t.Fatal(err)
	}
	if doc.UpdateCheck.State != updateStateAvailable || doc.UpdateCheck.LatestVersion != "v0.2.0" || doc.UpdateCheck.CurrentVersion != "v0.1.0" {
		t.Fatalf("unexpected update_available result: %+v", doc.UpdateCheck)
	}

	// 2. Up to date (v0.2.0 == v0.2.0).
	setInstalled("v0.2.0")
	out.Reset()
	if err := executeUpgradeCheck(t.Context(), f.host, globalOptions{jsonOutput: true}, &out); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(out.Bytes(), &doc); err != nil {
		t.Fatal(err)
	}
	if doc.UpdateCheck.State != updateStateUpToDate {
		t.Fatalf("expected up_to_date, got %+v", doc.UpdateCheck)
	}

	// 3. Non-release build (40-char commit SHA).
	setInstalled(strings.Repeat("d", 40))
	out.Reset()
	if err := executeUpgradeCheck(t.Context(), f.host, globalOptions{jsonOutput: true}, &out); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(out.Bytes(), &doc); err != nil {
		t.Fatal(err)
	}
	if doc.UpdateCheck.State != updateStateNonReleaseBuild || doc.UpdateCheck.LatestVersion != "v0.2.0" {
		t.Fatalf("expected non_release_build, got %+v", doc.UpdateCheck)
	}

	// 4. Bad signature -> unverified (never up_to_date!).
	setInstalled("v0.2.0")
	rf.assets["/download/v0.2.0/wefty-release-manifest.json.sig"] = []byte("corrupt sig")
	out.Reset()
	if err := executeUpgradeCheck(t.Context(), f.host, globalOptions{jsonOutput: true}, &out); err != nil {
		t.Fatalf("bad signature check must return advisory exit 0, got %v", err)
	}
	if err := json.Unmarshal(out.Bytes(), &doc); err != nil {
		t.Fatal(err)
	}
	if doc.UpdateCheck.State != updateStateUnverified || doc.UpdateCheck.Reason != "signature_invalid" {
		t.Fatalf("expected unverified/signature_invalid, got %+v", doc.UpdateCheck)
	}

	// 5. Offline server -> unverified (never up_to_date, exit 0!).
	rf.server.Close()
	out.Reset()
	if err := executeUpgradeCheck(t.Context(), f.host, globalOptions{jsonOutput: false}, &out); err != nil {
		t.Fatalf("offline check must not fail exit code: %v", err)
	}
	if !strings.Contains(out.String(), "unverified") || strings.Contains(out.String(), "Up to date") {
		t.Fatalf("offline text must say unverified and never up to date: %s", out.String())
	}

	// 6. WEFTY_NO_UPDATE_CHECK=1 disables outbound checks cleanly.
	t.Setenv(updateCheckNoEnv, "1")
	out.Reset()
	if err := executeUpgradeCheck(t.Context(), f.host, globalOptions{jsonOutput: true}, &out); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(out.Bytes(), &doc); err != nil {
		t.Fatal(err)
	}
	if doc.UpdateCheck.State != updateStateDisabled {
		t.Fatalf("expected disabled, got %+v", doc.UpdateCheck)
	}
}

func TestStatusAndDoctorUpdateCheckCachingAndNonBlockingOffline(t *testing.T) {
	f := healthyDoctorFixture(t, serviceplan.Join)
	paths, _ := resolveSetupPaths(f.home)
	receiptPath := filepath.Join(paths.config, setupManifestName)
	var m setupManifest
	b, _ := os.ReadFile(receiptPath)
	_ = json.Unmarshal(b, &m)
	m.InstalledVersion = "v0.1.0"
	b, _ = json.Marshal(m)
	if err := os.WriteFile(receiptPath, b, 0o600); err != nil {
		t.Fatal(err)
	}

	rf := newReleaseFixtureServer(t)
	rf.latestTag = "v0.2.0"
	rf.publishRelease(t, "v0.2.0", f.host.goos, runtime.GOARCH, "join", "skill\n", nil)
	client := rf.clientFor(f.host.goos, runtime.GOARCH)

	// Status populates 24h cache on first check and serves second check from cache.
	h := newStatusHarness(t)
	h.nodes = l1.NodeList{Nodes: []l1.Node{readyNode("studio-0123abcd")}}
	clients := h.clients()
	clients.nodeConfigPath = paths.nodeConfig
	clients.updateClient = client

	var out bytes.Buffer
	if err := executeStatus(t.Context(), clients, false, nil, &out, io.Discard); err != nil {
		t.Fatalf("status failed: %v", err)
	}
	if !strings.Contains(out.String(), "update available: v0.2.0") {
		t.Fatalf("status text missing update available notice:\n%s", out.String())
	}
	cachePath := filepath.Join(paths.config, updateCheckCacheName)
	info, err := os.Stat(cachePath)
	if err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("expected 0600 update cache at %s: %v", cachePath, err)
	}

	// Shut down server: second status call uses fresh cache with zero network traffic.
	rf.server.Close()
	out.Reset()
	if err := executeStatus(t.Context(), clients, true, nil, &out, io.Discard); err != nil {
		t.Fatalf("cached status failed: %v", err)
	}
	var st clusterStatus
	if err := json.Unmarshal(out.Bytes(), &st); err != nil {
		t.Fatal(err)
	}
	if st.UpdateCheck == nil || !st.UpdateCheck.Cached || st.UpdateCheck.State != updateStateAvailable {
		t.Fatalf("expected cached update_available in status JSON, got %+v", st.UpdateCheck)
	}

	// Fleet doctor reads cached update_available as advisory warning without failing Healthy!
	f.host.updateClient = client
	report, err := runFleetDoctor(t.Context(), f.host, globalOptions{}, paths, serviceplan.Join)
	if err != nil || !report.Healthy {
		t.Fatalf("advisory update warning must not fail doctor health or exit: healthy=%v err=%v", report.Healthy, err)
	}
	foundUpdateWarning := false
	for _, finding := range report.Findings {
		if finding.Check == "wefty-update" && finding.Severity == "warning" && strings.Contains(finding.Fix, "wefty upgrade --version v0.2.0") {
			foundUpdateWarning = true
		}
	}
	if !foundUpdateWarning {
		t.Fatalf("fleet doctor missing advisory wefty-update warning: %+v", report.Findings)
	}

	// Delete cache while server is offline: doctor stays healthy and reports unverified (never up_to_date!).
	_ = os.Remove(cachePath)
	reportOffline, err := runFleetDoctor(t.Context(), f.host, globalOptions{}, paths, serviceplan.Join)
	if err != nil || !reportOffline.Healthy {
		t.Fatalf("offline update check must not fail doctor health or exit: healthy=%v err=%v", reportOffline.Healthy, err)
	}
	if reportOffline.UpdateCheck == nil || reportOffline.UpdateCheck.State != updateStateUnverified {
		t.Fatalf("expected unverified offline update check in doctor, got %+v", reportOffline.UpdateCheck)
	}
}

type failOnAnyRoundTrip struct {
	t *testing.T
}

func (f failOnAnyRoundTrip) RoundTrip(r *http.Request) (*http.Response, error) {
	f.t.Errorf("unexpected outbound HTTP request in inactive rollout: %s %s", r.Method, r.URL.String())
	return nil, errors.New("outbound HTTP forbidden in inactive rollout")
}

func TestInactiveRolloutStatusDoctorCheckMakeNoOutboundRequests(t *testing.T) {
	if releaseverify.SignedReleasesActive() {
		t.Fatal("Gate 1 must have inactive signed rollout (empty TrustedKeys)")
	}
	prevTransport := http.DefaultTransport
	http.DefaultTransport = failOnAnyRoundTrip{t: t}
	t.Cleanup(func() { http.DefaultTransport = prevTransport })

	f := healthyDoctorFixture(t, serviceplan.Join)
	paths, _ := resolveSetupPaths(f.home)

	// 1. wefty upgrade --check: no outbound HTTP, exit 0, unverified/no_trusted_keys.
	var out bytes.Buffer
	if err := executeUpgradeCheck(t.Context(), f.host, globalOptions{jsonOutput: true}, &out); err != nil {
		t.Fatalf("inactive upgrade --check failed: %v", err)
	}
	var doc struct {
		UpdateCheck updateCheckResult `json:"update_check"`
	}
	if err := json.Unmarshal(out.Bytes(), &doc); err != nil {
		t.Fatal(err)
	}
	if doc.UpdateCheck.State != updateStateUnverified || doc.UpdateCheck.Reason != "no_trusted_keys" {
		t.Fatalf("unexpected inactive --check result: %+v", doc.UpdateCheck)
	}

	// 2. wefty status: no outbound HTTP, update_check omitted, normal exit 0.
	h := newStatusHarness(t)
	h.nodes = l1.NodeList{Nodes: []l1.Node{readyNode("studio-0123abcd")}}
	clients := h.clients()
	clients.nodeConfigPath = paths.nodeConfig
	out.Reset()
	if err := executeStatus(t.Context(), clients, true, nil, &out, io.Discard); err != nil {
		t.Fatalf("inactive status failed: %v", err)
	}
	var st clusterStatus
	if err := json.Unmarshal(out.Bytes(), &st); err != nil {
		t.Fatal(err)
	}
	if st.UpdateCheck != nil {
		t.Fatalf("inactive status should omit update_check without cache, got %+v", st.UpdateCheck)
	}

	// 3. fleet doctor: no outbound HTTP, Healthy=true, exit 0, informational unverified.
	report, err := runFleetDoctor(t.Context(), f.host, globalOptions{}, paths, serviceplan.Join)
	if err != nil || !report.Healthy {
		t.Fatalf("inactive fleet doctor failed: healthy=%v err=%v", report.Healthy, err)
	}
	if report.UpdateCheck == nil || report.UpdateCheck.State != updateStateUnverified || report.UpdateCheck.Reason != "no_trusted_keys" {
		t.Fatalf("unexpected inactive doctor update_check: %+v", report.UpdateCheck)
	}

	// 4. Even when TrustedKeys is populated (Gate 2) while DefaultToSignedReleases is false,
	// status and doctor STILL make zero outbound HTTP requests!
	rf := newReleaseFixtureServer(t)
	prevKeys := releaseverify.TrustedKeys
	prevDefault := releaseverify.DefaultToSignedReleases
	releaseverify.TrustedKeys = []releaseverify.TrustedKey{rf.key}
	releaseverify.DefaultToSignedReleases = false
	t.Cleanup(func() {
		releaseverify.TrustedKeys = prevKeys
		releaseverify.DefaultToSignedReleases = prevDefault
	})
	out.Reset()
	if err := executeStatus(t.Context(), clients, true, nil, &out, io.Discard); err != nil {
		t.Fatalf("status with embedded keys but inactive rollout failed: %v", err)
	}
	report2, err := runFleetDoctor(t.Context(), f.host, globalOptions{}, paths, serviceplan.Join)
	if err != nil || !report2.Healthy {
		t.Fatalf("doctor with embedded keys but inactive rollout failed: healthy=%v err=%v", report2.Healthy, err)
	}
	if report2.UpdateCheck == nil || report2.UpdateCheck.State != updateStateUnverified || report2.UpdateCheck.Reason != "rollout_inactive" {
		t.Fatalf("expected rollout_inactive when keys exist but default rollout is off, got %+v", report2.UpdateCheck)
	}
}

func TestUpgradeCheckAndDoctorDistinguishAheadOfLatest(t *testing.T) {
	f := healthyDoctorFixture(t, serviceplan.Join)
	paths, _ := resolveSetupPaths(f.home)
	receiptPath := filepath.Join(paths.config, setupManifestName)
	var m setupManifest
	b, _ := os.ReadFile(receiptPath)
	_ = json.Unmarshal(b, &m)
	m.InstalledVersion = "v0.3.0"
	b, _ = json.Marshal(m)
	if err := os.WriteFile(receiptPath, b, 0o600); err != nil {
		t.Fatal(err)
	}

	rf := newReleaseFixtureServer(t)
	rf.latestTag = "v0.2.0"
	rf.publishRelease(t, "v0.2.0", f.host.goos, runtime.GOARCH, "join", "skill\n", nil)
	client := rf.clientFor(f.host.goos, runtime.GOARCH)
	f.host.upgrade = &upgradeHost{releaseClient: client}
	f.host.updateClient = client

	var out bytes.Buffer
	if err := executeUpgradeCheck(t.Context(), f.host, globalOptions{jsonOutput: false}, &out); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.String(), "newer than the latest verified stable release v0.2.0") || strings.Contains(out.String(), "Up to date") {
		t.Fatalf("ahead_of_latest text must not say Up to date: %s", out.String())
	}

	out.Reset()
	if err := executeUpgradeCheck(t.Context(), f.host, globalOptions{jsonOutput: true}, &out); err != nil {
		t.Fatal(err)
	}
	var doc struct {
		UpdateCheck updateCheckResult `json:"update_check"`
	}
	if err := json.Unmarshal(out.Bytes(), &doc); err != nil {
		t.Fatal(err)
	}
	if doc.UpdateCheck.State != updateStateAheadOfLatest || doc.UpdateCheck.LatestVersion != "v0.2.0" {
		t.Fatalf("expected ahead_of_latest, got %+v", doc.UpdateCheck)
	}

	report, err := runFleetDoctor(t.Context(), f.host, globalOptions{}, paths, serviceplan.Join)
	if err != nil || !report.Healthy {
		t.Fatalf("ahead_of_latest doctor must stay healthy: healthy=%v err=%v", report.Healthy, err)
	}
	if report.UpdateCheck == nil || report.UpdateCheck.State != updateStateAheadOfLatest {
		t.Fatalf("expected ahead_of_latest in doctor, got %+v", report.UpdateCheck)
	}
	foundAhead := false
	for _, finding := range report.Findings {
		if finding.Check == "wefty-update" && finding.Severity == "ok" && strings.Contains(finding.Detail, "newer than latest verified stable release v0.2.0") {
			foundAhead = true
		}
	}
	if !foundAhead {
		t.Fatalf("doctor missing informational ahead_of_latest finding: %+v", report.Findings)
	}
}
