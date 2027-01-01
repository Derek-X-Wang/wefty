package main

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/Derek-X-Wang/wefty/fabric"
	"github.com/Derek-X-Wang/wefty/internal/connprofile"
	"github.com/Derek-X-Wang/wefty/internal/fabricconfig"
	"github.com/Derek-X-Wang/wefty/internal/nodeload"
	"github.com/Derek-X-Wang/wefty/l3"
)

const syntheticAcceptedRun = "run_0123456789abcdef0123456789abcdef"

const syntheticPublicExec = "/usr/local/bin/wefty"
const defaultAcceptanceCancel = "/usr/bin/env -u WEFTY_PROFILE -u WEFTY_L1_ADDR -u WEFTY_L3_ADDR -u WEFTY_CLIENT_SOCKET -u WEFTY_DEV_PLAIN_USER_ID -u WEFTY_DEV_PLAIN_DEVICE_ID -u WEFTY_DEV_PLAIN_FABRIC_ID -u TS_AUTHKEY -u TS_CONTROL_URL '/usr/local/bin/wefty' cancel"
const acceptanceHintStart = "wefty: cancel only on the same machine, as the same user, with the same HOME and unchanged connection config. Run `"

func TestExecAcceptanceCancelRoute(t *testing.T) {
	for _, tc := range []struct {
		name       string
		options    globalOptions
		config     fabricconfig.Config
		env        map[string]string
		unverified bool
		want       string
	}{
		{
			name:    "ordinary default connection profile",
			options: globalOptions{l1Address: "127.0.0.1:47101", l3Address: "127.0.0.1:47102"},
			config:  fabricconfig.Config{Mode: "plain"},
			want:    defaultAcceptanceCancel,
		},
		{
			name:    "default enrolled participant",
			options: globalOptions{l1Address: l3.DefaultL1Address, l3Address: l3.DefaultL3Address},
			config:  fabricconfig.Config{Mode: "tsnet", ExpectedIdentity: &fabric.Identity{NodeID: "synthetic"}},
			want:    defaultAcceptanceCancel,
		},
		{
			name: "explicit safe alternate endpoints override environment",
			options: globalOptions{l1Address: "127.0.0.1:42101", l3Address: "[::1]:42102",
				explicitFlags: map[string]bool{"l1": true, "l3": true, "fabric": true}},
			config: fabricconfig.Config{Mode: "plain"},
			env:    map[string]string{"WEFTY_L1_ADDR": "unused", "WEFTY_L3_ADDR": "unused"},
			want:   strings.TrimSuffix(defaultAcceptanceCancel, " cancel") + " --fabric=plain --l1='127.0.0.1:42101' --l3='[::1]:42102' cancel",
		},
		{
			name: "only L3 explicitly selected",
			options: globalOptions{l1Address: l3.DefaultL1Address, l3Address: "127.0.0.1:42102",
				explicitFlags: map[string]bool{"l3": true}},
			config: fabricconfig.Config{Mode: "plain"},
			want:   strings.TrimSuffix(defaultAcceptanceCancel, " cancel") + " --l3='127.0.0.1:42102' cancel",
		},
		{
			name:    "named profile",
			options: globalOptions{profilePath: "synthetic-profile"},
		},
		{
			name: "hidden state selector", options: globalOptions{explicitFlags: map[string]bool{"state-dir": true}},
		},
		{
			name: "explicit secret-bearing selector", options: globalOptions{explicitFlags: map[string]bool{"auth-key": true}},
		},
		{
			name: "unrepresentable alternate endpoint", options: globalOptions{l3Address: "https://example.invalid/synthetic-token", explicitFlags: map[string]bool{"l3": true}},
		},
		{
			name: "non-public logical endpoint", options: globalOptions{l3Address: "wefty://node/synthetic", explicitFlags: map[string]bool{"l3": true}},
		},
		{
			name: "wrapper endpoint override", env: map[string]string{"WEFTY_L3_ADDR": "synthetic"},
		},
		{
			name: "wrapper profile override", env: map[string]string{"WEFTY_PROFILE": "synthetic"},
		},
		{
			name: "wrapper socket override", env: map[string]string{"WEFTY_CLIENT_SOCKET": "synthetic"},
		},
		{
			name: "wrapper coordinator override", env: map[string]string{"TS_CONTROL_URL": "synthetic"},
		},
		{
			name: "legacy embedded network", config: fabricconfig.Config{Mode: "tsnet"},
		},
		{
			name: "unknown invocation or redirected stream", unverified: true,
		},
		{
			name: "JSON stream", options: globalOptions{jsonOutput: true},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.options.l1Address == "" {
				tc.options.l1Address = l3.DefaultL1Address
			}
			if tc.options.l3Address == "" {
				tc.options.l3Address = l3.DefaultL3Address
			}
			if tc.config.Mode == "" {
				tc.config.Mode = "plain"
			}
			binary := syntheticPublicExec
			if tc.unverified {
				binary = ""
			}
			got := execAcceptanceCancelPrefix(tc.options, tc.config, func(name string) string { return tc.env[name] }, binary)
			if got != tc.want {
				t.Errorf("prefix = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestExecAcceptanceUsesResolvedProfileAndFlagPrecedence(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	for _, name := range []string{"WEFTY_PROFILE", "WEFTY_L1_ADDR", "WEFTY_L3_ADDR", "WEFTY_CLIENT_SOCKET", "WEFTY_DEV_PLAIN_USER_ID", "WEFTY_DEV_PLAIN_DEVICE_ID", "WEFTY_DEV_PLAIN_FABRIC_ID", "TS_AUTHKEY", "TS_CONTROL_URL", nodeload.Environment} {
		t.Setenv(name, "")
	}
	path, err := connprofile.DefaultPath(home)
	if err != nil {
		t.Fatal(err)
	}
	profile := connprofile.Profile{Version: connprofile.Version, Fabric: "plain", L1Address: "127.0.0.1:42101", L3Address: "127.0.0.1:42102"}
	if err := connprofile.Write(path, profile); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, env, wantL3 string
		flags             []string
		want              string
	}{
		{name: "profile", wantL3: profile.L3Address, want: defaultAcceptanceCancel},
		{name: "environment overrides profile", env: "127.0.0.1:43102", wantL3: "127.0.0.1:43102"},
		{name: "flag overrides environment and profile", env: "127.0.0.1:43102", wantL3: "127.0.0.1:44102",
			flags: []string{"--l3", "127.0.0.1:44102"}, want: strings.TrimSuffix(defaultAcceptanceCancel, " cancel") + " --l3='127.0.0.1:44102' cancel"},
		{name: "named profile", flags: []string{"--profile", path}, wantL3: profile.L3Address},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("WEFTY_L3_ADDR", tc.env)
			args := append(append([]string{}, tc.flags...), "exec", "--", "synthetic")
			options, command, err := parseGlobalOptions(args, io.Discard)
			if err != nil {
				t.Fatal(err)
			}
			if err := applyConnectionProfile(&options); err != nil {
				t.Fatal(err)
			}
			resolveFabricEnvironment(&options)
			config, err := commandFabricConfig(options, command)
			if err != nil {
				t.Fatal(err)
			}
			cancelConfig, err := commandFabricConfig(options, []string{"cancel", syntheticAcceptedRun})
			if err != nil || !reflect.DeepEqual(config, cancelConfig) {
				t.Fatal("exec and cancel must select the same client Fabric")
			}
			if options.l1Address != profile.L1Address || options.l3Address != tc.wantL3 {
				t.Fatal("unexpected resolved endpoints")
			}
			if got := execAcceptanceCancelPrefix(options, config, os.Getenv, syntheticPublicExec); got != tc.want {
				t.Errorf("prefix = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestExecAcceptancePinsVerifiedBinaryAfterOneShotPath(t *testing.T) {
	dir := t.TempDir()
	binary := filepath.Join(dir, "wefty")
	wrapper := filepath.Join(dir, "wrapper")
	link := filepath.Join(dir, "link")
	for _, path := range []string{binary, wrapper} {
		if err := os.WriteFile(path, []byte("synthetic"), 0700); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Symlink(binary, link); err != nil {
		t.Fatal(err)
	}
	// Simulate the lookup while a one-command PATH selects the binary, then
	// the lookup after that PATH ends. Neither fixture is executed.
	canonical, err := filepath.EvalSymlinks(binary)
	if err != nil {
		t.Fatal(err)
	}
	if got := verifiedExecBinary(link, binary); got != canonical {
		t.Fatal("symlink must resolve to the verified binary")
	}
	for _, lookup := range []string{wrapper, filepath.Join(dir, "missing"), "wefty"} {
		if verifiedExecBinary(binary, lookup) != "" {
			t.Fatal("a different or unverified lookup must not produce a binary")
		}
	}
	if verifiedExecBinary("wefty", binary) != "" || safeExecDisplayPath(canonical, dir) {
		t.Fatal("relative or private executable paths must not be displayed")
	}
	options := globalOptions{l1Address: l3.DefaultL1Address, l3Address: l3.DefaultL3Address}
	config := fabricconfig.Config{Mode: "plain"}
	getenv := func(string) string { return "" }
	// A synthetic verified public executable remains the exact command even
	// if the next PATH would select a different one. No bare name is emitted.
	alternate := "/opt/homebrew/bin/wefty"
	if got := execAcceptanceCancelPrefix(options, config, getenv, alternate); got != strings.Replace(defaultAcceptanceCancel, syntheticPublicExec, alternate, 1) {
		t.Errorf("prefix did not pin the selected executable: %q", got)
	}
	for _, path := range []string{"", "wefty", canonical, "/private/synthetic/wefty"} {
		if got := execAcceptanceCancelPrefix(options, config, getenv, path); got != "" {
			t.Fatal("unverified or private path produced a hint")
		}
	}
	if directExecTerminalBinary(io.Discard, os.Stderr) != "" || directExecTerminalBinary(os.Stdout, io.Discard) != "" {
		t.Fatal("redirected output must suppress acceptance hints")
	}
}

func TestExecAcceptanceStandardInstallUsesLiteralHomeToken(t *testing.T) {
	// Resolve the fixture root so a platform's temporary-directory alias is
	// distinct from the intentionally ambiguous HOME below.
	home, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	standard := filepath.Join(home, ".local", "bin", "wefty")
	if err := os.MkdirAll(filepath.Dir(standard), 0700); err != nil {
		t.Fatal(err)
	}
	other := filepath.Join(home, "other-wefty")
	for _, path := range []string{standard, other} {
		if err := os.WriteFile(path, []byte("synthetic"), 0700); err != nil {
			t.Fatal(err)
		}
	}
	alias := filepath.Join(t.TempDir(), "home-alias")
	if err := os.Symlink(home, alias); err != nil {
		t.Fatal(err)
	}
	options := globalOptions{l1Address: l3.DefaultL1Address, l3Address: l3.DefaultL3Address}
	config := fabricconfig.Config{Mode: "plain"}
	getenv := func(string) string { return "" }
	const wantToken = `"$HOME/.local/bin/wefty"`
	wantPrefix := strings.Replace(defaultAcceptanceCancel, "'"+syntheticPublicExec+"'", wantToken, 1)
	for _, tc := range []struct {
		name, binary, lookup, home, want string
	}{
		{"matching setup install", standard, standard, home, wantToken},
		{"different executable", other, other, home, ""},
		{"relative executable", "wefty", standard, home, ""},
		{"relative HOME", standard, standard, ".", ""},
		{"unclean HOME", standard, standard, home + "/.", ""},
		{"ambiguous HOME alias", filepath.Join(alias, ".local", "bin", "wefty"), standard, alias, ""},
		{"PATH wrapper", standard, other, home, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			binary := execAcceptanceDisplayBinary(verifiedExecBinary(tc.binary, tc.lookup), tc.home)
			if binary != tc.want {
				t.Fatal("unexpected executable display token")
			}
			prefix := execAcceptanceCancelPrefix(options, config, getenv, binary)
			want := ""
			if tc.want != "" {
				want = wantPrefix
			}
			if prefix != want || strings.Contains(prefix, home) {
				t.Fatal("expected only the literal standard installation token, or no hint")
			}
		})
	}
}

func TestExecAcceptanceCallerContext(t *testing.T) {
	const home = "/synthetic/home"
	for _, tc := range []struct {
		name, currentHome string
		uid, effectiveUID int
		env               map[string]string
		want              bool
	}{
		{name: "ordinary local account", currentHome: home, uid: 501, effectiveUID: 501, want: true},
		{name: "different HOME", currentHome: "/synthetic/other", uid: 501, effectiveUID: 501},
		{name: "unknown HOME", uid: 501, effectiveUID: 501},
		{name: "different effective user", currentHome: home, uid: 501, effectiveUID: 502},
		{name: "root", currentHome: home},
		{name: "sudo context", currentHome: home, uid: 501, effectiveUID: 501, env: map[string]string{"SUDO_USER": "synthetic"}},
		{name: "SSH terminal context", currentHome: home, uid: 501, effectiveUID: 501, env: map[string]string{"SSH_TTY": "synthetic"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := execAcceptanceCallerContext(tc.currentHome, home, tc.uid, tc.effectiveUID, func(name string) string { return tc.env[name] })
			if got != tc.want {
				t.Errorf("caller context allowed = %t, want %t", got, tc.want)
			}
		})
	}
	if !safeExecDisplayPath(syntheticPublicExec, home) || safeExecDisplayPath(syntheticPublicExec, "/usr/local") || safeExecDisplayPath(home+"/wefty", home) {
		t.Fatal("only public paths outside the caller's HOME may be displayed")
	}
}

func TestExecAcceptanceHintOutput(t *testing.T) {
	withRoute := context.WithValue(t.Context(), execAcceptanceRouteKey{}, defaultAcceptanceCancel)
	cancelled, stop := context.WithCancel(withRoute)
	stop()
	for _, tc := range []struct {
		name string
		ctx  context.Context
		json bool
		id   string
		want string
	}{
		{"accepted Run", withRoute, false, syntheticAcceptedRun, acceptanceHintStart + defaultAcceptanceCancel + " " + syntheticAcceptedRun + "`\n"},
		{"unknown route", t.Context(), false, syntheticAcceptedRun, ""},
		{"JSON", withRoute, true, syntheticAcceptedRun, ""},
		{"interrupted", cancelled, false, syntheticAcceptedRun, ""},
		{"not a typed Run", withRoute, false, "job_0123456789abcdef0123456789abcdef", ""},
		{"untrusted handle", withRoute, false, "run_$(synthetic)", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var stderr bytes.Buffer
			writeExecAcceptanceHint(tc.ctx, &stderr, tc.json, tc.id)
			if stderr.String() != tc.want {
				t.Errorf("stderr = %q, want %q", stderr.String(), tc.want)
			}
		})
	}

	// Detach returns immediately without any observation or cancellation. Its
	// machine-readable stdout and stderr remain exactly as before.
	for _, jsonOutput := range []bool{false, true} {
		var stdout, stderr bytes.Buffer
		if err := observeSubmittedExecRun(withRoute, nil, syntheticAcceptedRun, "", execCapture{}, false, true, jsonOutput, &stdout, &stderr); err != nil {
			t.Fatal(err)
		}
		wantOut := syntheticAcceptedRun + "\n"
		wantErr := acceptanceHintStart + defaultAcceptanceCancel + " " + syntheticAcceptedRun + "`\n"
		if jsonOutput {
			wantOut = `{"run_id":"` + syntheticAcceptedRun + `"}` + "\n"
			wantErr = ""
		}
		if stdout.String() != wantOut || stderr.String() != wantErr {
			t.Errorf("detach json=%t stdout=%q stderr=%q", jsonOutput, stdout.String(), stderr.String())
		}
	}
}

func TestExecAcceptanceHintKeepsObservationContract(t *testing.T) {
	for _, jsonOutput := range []bool{false, true} {
		var baselineOut, baselineErr string
		var baselineReads, baselineWaits int
		for _, prefix := range []string{"", defaultAcceptanceCancel} {
			var stdout, stderr bytes.Buffer
			var reads, waits, records int
			transport := storageRoundTripFunc(func(r *http.Request) (*http.Response, error) {
				if r.Method != http.MethodGet {
					t.Fatalf("unexpected mutation during observation: %s", r.Method)
				}
				reads++
				var body string
				switch r.URL.Path {
				case "/v1/runs/" + syntheticAcceptedRun + "/logs":
					body = `{"events":[]}`
				case "/v1/runs/" + syntheticAcceptedRun:
					records++
					status := "running"
					if records > 1 {
						status = "succeeded"
					}
					body = `{"run_id":"` + syntheticAcceptedRun + `","status":"` + status + `"}`
				default:
					t.Fatalf("unexpected read: %s", r.URL.Path)
				}
				return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(body))}, nil
			})
			clients := &apiClients{
				l3: &apiClient{client: &http.Client{Transport: transport}},
				wait: func(context.Context, time.Duration) error {
					waits++
					return nil
				},
			}
			ctx := context.WithValue(t.Context(), execAcceptanceRouteKey{}, prefix)
			if err := observeSubmittedExecRun(ctx, clients, syntheticAcceptedRun, "", execCapture{}, false, false, jsonOutput, &stdout, &stderr); err != nil {
				t.Fatal(err)
			}
			if prefix == "" {
				baselineOut, baselineErr = stdout.String(), stderr.String()
				baselineReads, baselineWaits = reads, waits
				continue
			}
			wantErr := baselineErr
			if !jsonOutput {
				acceptance := "wefty: run " + syntheticAcceptedRun + "\n"
				hint := acceptanceHintStart + prefix + " " + syntheticAcceptedRun + "`\n"
				wantErr = strings.Replace(baselineErr, acceptance, acceptance+hint, 1)
			}
			if stdout.String() != baselineOut || stderr.String() != wantErr || reads != baselineReads || waits != baselineWaits {
				t.Fatalf("changed observation json=%t reads=%d waits=%d stdout=%q stderr=%q", jsonOutput, reads, waits, stdout.String(), stderr.String())
			}
		}
	}
}
