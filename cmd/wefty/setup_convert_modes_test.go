package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/Derek-X-Wang/wefty/internal/serviceplan"
)

func folderMode(t *testing.T, path string) os.FileMode {
	t.Helper()
	info, err := os.Lstat(path)
	if err != nil {
		t.Fatal(err)
	}
	return info.Mode().Perm()
}

func setFolderMode(t *testing.T, path string, mode os.FileMode) {
	t.Helper()
	if err := os.Chmod(path, mode); err != nil {
		t.Fatal(err)
	}
}

func TestSetupConvertMakesOnlyItsConfigPrivateAfterHistory(t *testing.T) {
	for _, tc := range []struct {
		boundary string
		want     os.FileMode
	}{
		{"convert:drain", 0755},
		{"convert:readonly", 0755},
		{"convert:history", 0755},
		{"convert:joining", 0755},
		{"stage-record", 0700},
		{"committed", 0700},
	} {
		t.Run(tc.boundary, func(t *testing.T) {
			f := newConversionFixture(t)
			paths, _ := resolveSetupPaths(f.home)
			parent := filepath.Dir(paths.config)
			setFolderMode(t, parent, 0755)
			setFolderMode(t, paths.config, 0755)
			setFolderMode(t, paths.launchAgents, 0700)
			request := f.request(t)
			reached := false
			request.afterFleetStep = func(step string) error {
				if step == tc.boundary {
					reached = true
					return errors.New("injected interruption")
				}
				return nil
			}
			if _, err := runSetup(t.Context(), f.host, request); err == nil || !reached {
				t.Fatalf("interruption reached=%t err=%v", reached, err)
			}
			if got := folderMode(t, paths.config); got != tc.want {
				t.Fatalf("interrupted configuration mode %04o, want %04o", got, tc.want)
			}
			if _, err := runSetup(t.Context(), f.host, f.request(t)); err != nil {
				t.Fatalf("resume: %v", err)
			}
			for path, want := range map[string]os.FileMode{paths.config: 0700, parent: 0755, paths.launchAgents: 0700} {
				if got := folderMode(t, path); got != want {
					t.Errorf("%s mode %04o, want %04o", path, got, want)
				}
			}
		})
	}
}

func TestConversionConfigModeNeedsOwnedUnlinkedFolder(t *testing.T) {
	for _, tc := range []struct {
		// replaced is a link found where setup had resolved a real folder.
		name, replaced string
		uid            int
		want           os.FileMode
		note, fails    bool
	}{
		{name: "resolved path", uid: os.Geteuid(), want: 0700},
		{name: "linked folder", replaced: "linked", uid: os.Geteuid(), want: 0755, fails: true},
		{name: "linked parent", replaced: setupFolders.config, uid: os.Geteuid(), want: 0755, fails: true},
		{name: "foreign owner", uid: os.Geteuid() + 1, want: 0755, note: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			home, err := filepath.EvalSymlinks(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			parent := filepath.Join(home, "dotfiles")
			target := filepath.Join(parent, "wefty")
			makeSharedFolder(t, target)
			setFolderMode(t, parent, 0755)
			linkFolder(t, home, ".config", "dotfiles")
			linkFolder(t, home, "linked", filepath.Join("dotfiles", "wefty"))
			paths, err := resolveSetupPaths(home)
			if err != nil {
				t.Fatal(err)
			}
			if tc.replaced != "" {
				paths.configRel = tc.replaced
			}
			root, err := os.OpenRoot(home)
			if err != nil {
				t.Fatal(err)
			}
			defer root.Close()
			change, note, err := makeConversionConfigPrivate(root, paths, tc.uid)
			if (err != nil) != tc.fails || (note != "") != tc.note || (change != "") != (tc.want == 0700) {
				t.Fatalf("private configuration folder: change=%q note=%q err=%v", change, note, err)
			}
			if got := folderMode(t, target); got != tc.want {
				t.Fatalf("configuration mode %04o, want %04o", got, tc.want)
			}
			if got := folderMode(t, parent); got != 0755 {
				t.Fatalf("parent mode changed to %04o", got)
			}
		})
	}
}

// makeSharedFolder creates a folder with the mode that other programs need.
func makeSharedFolder(t *testing.T, path string) {
	t.Helper()
	if err := os.MkdirAll(path, 0755); err != nil {
		t.Fatal(err)
	}
	setFolderMode(t, path, 0755)
}

// linkFolder makes home/name a link to home/target.
func linkFolder(t *testing.T, home, name, target string) {
	t.Helper()
	link := filepath.Join(home, name)
	if err := os.MkdirAll(filepath.Dir(link), 0755); err != nil {
		t.Fatal(err)
	}
	relative, err := filepath.Rel(filepath.Dir(link), filepath.Join(home, target))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(relative, link); err != nil {
		t.Fatal(err)
	}
}

// Setup accepts a configuration folder reached through links inside home. Only
// a separate folder becomes private. A shared one keeps the mode that plain
// setup accepted, through interruptions too, so doctor's verdict on every
// folder stays what it was before conversion changed any configuration mode.
func TestSetupConvertKeepsSharedConfigModes(t *testing.T) {
	skill := setupFolders.skills[0]
	for _, tc := range []struct {
		name, folder, link, target string
		want                       os.FileMode
		// configError is doctor's demand for 0700 on a folder left at 0755. One
		// path that is also the binary or skill folder is checked for 0755 only.
		configError bool
	}{
		{name: "dedicated parent alias", folder: "dotfiles/wefty", link: ".config", target: "dotfiles", want: 0700},
		{name: "config is the binary folder", folder: setupFolders.bin, link: setupFolders.config, target: setupFolders.bin, want: 0755},
		{name: "binary folder is config", folder: setupFolders.config, link: setupFolders.bin, target: setupFolders.config, want: 0755},
		{name: "config parent is the skill parent", folder: skill, link: ".config", target: filepath.Dir(skill), want: 0755},
		{name: "skill parent is the config parent", folder: setupFolders.config, link: filepath.Dir(skill), target: ".config", want: 0755},
		{name: "other letter case", folder: skill, link: ".config", target: ".CLAUDE/skills", want: 0755, configError: true},
		{name: "binary folder inside config", folder: setupFolders.config + "/bin", link: setupFolders.bin, target: setupFolders.config + "/bin", want: 0755, configError: true},
		{name: "config linked to another folder", folder: "shared", link: setupFolders.config, target: "shared", want: 0755, configError: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newConversionFixture(t, func(home string) {
				makeSharedFolder(t, filepath.Join(home, tc.folder))
				if _, err := os.Stat(filepath.Join(home, tc.target)); errors.Is(err, os.ErrNotExist) {
					t.Skip("this file system separates names by letter case")
				}
				linkFolder(t, home, tc.link, tc.target)
			})
			paths, err := resolveSetupPaths(f.home)
			if err != nil {
				t.Fatal(err)
			}
			setFolderMode(t, paths.config, 0755)
			folders := append([]string{paths.binRel, paths.dataRel, paths.logsRel, paths.launchAgentsRel, filepath.Dir(paths.configRel)}, paths.skillTargets...)
			before := map[string]os.FileMode{}
			for _, folder := range folders {
				before[folder] = folderMode(t, filepath.Join(f.home, folder))
			}
			check := func(when string, want os.FileMode) {
				t.Helper()
				if got := folderMode(t, paths.config); got != want {
					t.Fatalf("%s: configuration mode %04o, want %04o", when, got, want)
				}
				for folder, mode := range before {
					if got := folderMode(t, filepath.Join(f.home, folder)); got != mode {
						t.Errorf("%s: %s mode %04o, want %04o", when, folder, got, mode)
					}
				}
			}
			// The first stop is past the point of no return but before the mode
			// step. The second is after it, so its report must name the result.
			for _, stop := range []struct {
				boundary string
				want     os.FileMode
			}{{"convert:joining", 0755}, {"stage-record", tc.want}} {
				request := f.request(t)
				reached := false
				request.afterFleetStep = func(step string) error {
					if step == stop.boundary {
						reached = true
						return errors.New("injected interruption")
					}
					return nil
				}
				report, err := runSetup(t.Context(), f.host, request)
				if err == nil || !reached {
					t.Fatalf("%s: interruption reached=%t err=%v", stop.boundary, reached, err)
				}
				check(stop.boundary, stop.want)
				changed := strings.Contains(strings.Join(report.Changes, "\n"), "configuration folder mode to 0700")
				if want := stop.boundary == "stage-record" && tc.want == 0700; changed != want {
					t.Errorf("%s: mode change reported=%t, want %t: %v", stop.boundary, changed, want, report.Changes)
				}
			}
			report, err := runSetup(t.Context(), f.host, f.request(t))
			if err != nil {
				t.Fatalf("resume: %v", err)
			}
			check("converted", tc.want)
			kept := strings.Contains(strings.Join(report.Notes, "\n"), "kept mode 0755 on the configuration folder")
			if want := tc.want == 0755; kept != want {
				t.Errorf("kept mode reported=%t, want %t: %v", kept, want, report.Notes)
			}
			f.host.doctorCommand = func(_ context.Context, name string, _ ...string) ([]byte, error) {
				return nil, errors.New("joining doctor must not probe the host: " + name)
			}
			// Only the folder findings matter here; this fixture has no tools.
			doctor, _ := runFleetDoctor(t.Context(), f.host, globalOptions{}, paths, serviceplan.Join)
			seen, failed := 0, 0
			for _, finding := range doctor.Findings {
				if !strings.HasPrefix(finding.Check, "path:") {
					continue
				}
				seen++
				if finding.Severity == "ok" {
					continue
				}
				failed++
				if finding.Check != "path:"+paths.configRel || !strings.Contains(finding.Detail, "want 0700") {
					t.Errorf("unexpected folder finding: %+v", finding)
				}
			}
			if seen == 0 || (failed == 1) != tc.configError || failed > 1 {
				t.Errorf("doctor folder findings: seen=%d failed=%d, want configuration error=%t", seen, failed, tc.configError)
			}
		})
	}
}

// This is the reported machine: a completed rolling upgrade, an existing 0755
// configuration folder and an owner-only LaunchAgents folder.
func TestSetupConvertedRollingInstallPassesDoctor(t *testing.T) {
	f, paths, _ := newConvertibleRollingFixture(t)
	tools := filepath.Join(f.home, "tools")
	if err := os.Mkdir(tools, 0700); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"go", "git", "node", "gh", "claude", "codex"} {
		if err := os.WriteFile(filepath.Join(tools, name), []byte("#!/bin/sh\nexit 0\n"), 0700); err != nil {
			t.Fatal(err)
		}
	}
	f.loginPATH = tools
	f.host.doctorCommand = func(_ context.Context, name string, _ ...string) ([]byte, error) {
		return nil, errors.New("joining doctor must not probe the host: " + name)
	}
	setFolderMode(t, paths.config, 0755)
	setFolderMode(t, paths.launchAgents, 0700)
	if _, err := runSetup(t.Context(), f.host, f.request(t)); err != nil {
		t.Fatal(err)
	}
	f.host.euid = os.Geteuid()
	before := doctorFileMetadata(t, f.home)
	report, err := runFleetDoctor(t.Context(), f.host, globalOptions{}, paths, serviceplan.Join)
	if err != nil || !report.Healthy {
		t.Fatalf("doctor exit %d: %v\n%+v", commandExitCode(err), err, report)
	}
	after := doctorFileMetadata(t, f.home)
	for name, want := range before {
		if after[name] != want {
			t.Errorf("doctor changed %s", name)
		}
	}
	if len(after) != len(before) {
		t.Error("doctor added or removed files")
	}
}
