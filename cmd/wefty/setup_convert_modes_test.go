package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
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
		name, folder string
		uid          int
		want         os.FileMode
	}{
		// Setup resolves a link that stays inside home before conversion starts.
		{"resolved path", "", os.Geteuid(), 0700},
		{"linked folder", "linked", os.Geteuid(), 0755},
		{"linked parent", setupFolders.config, os.Geteuid(), 0755},
		{"foreign owner", "", os.Geteuid() + 1, 0755},
	} {
		t.Run(tc.name, func(t *testing.T) {
			home, err := filepath.EvalSymlinks(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			parent := filepath.Join(home, "dotfiles")
			target := filepath.Join(parent, "wefty")
			if err := os.MkdirAll(target, 0755); err != nil {
				t.Fatal(err)
			}
			setFolderMode(t, parent, 0755)
			setFolderMode(t, target, 0755)
			for link, to := range map[string]string{".config": "dotfiles", "linked": filepath.Join("dotfiles", "wefty")} {
				if err := os.Symlink(to, filepath.Join(home, link)); err != nil {
					t.Fatal(err)
				}
			}
			folder := tc.folder
			if folder == "" {
				paths, err := resolveSetupPaths(home)
				if err != nil {
					t.Fatal(err)
				}
				folder = paths.configRel
			}
			root, err := os.OpenRoot(home)
			if err != nil {
				t.Fatal(err)
			}
			defer root.Close()
			if err := makeConversionConfigPrivate(root, folder, tc.uid); (err == nil) != (tc.want == 0700) {
				t.Fatalf("private configuration folder: %v", err)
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
