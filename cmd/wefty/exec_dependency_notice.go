package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"
)

// Check only the checkout root and command folder, using the caller's Git view
// just as capture does. This advisory must not delay submission indefinitely.
func writeExecIgnoredDependencyNotice(caller context.Context, stderr io.Writer, capture *execCapture) bool {
	if capture.localRoot == "" {
		return false
	}
	folders := []string{"."}
	if capture.Folder != "." {
		folders = append(folders, capture.Folder)
	}
	ctx, stop := context.WithTimeout(caller, 2*time.Second)
	defer stop()
	linked, external := capturedExecDependencyLinks(ctx, capture, folders)
	shown := writeExecIgnoredFoldersNotice(ctx, stderr, capture, folders, linked)
	if external && ctx.Err() == nil {
		if _, err := fmt.Fprintln(stderr, "wefty: captured node_modules symlink points outside the repository; its target is not included in the run snapshot. Install dependencies inside the command, for example: wefty exec -- sh -c 'npm ci && npm test'."); err == nil {
			if !slices.Contains(capture.noticedDependencies, "node_modules") {
				capture.noticedDependencies = append(capture.noticedDependencies, "node_modules")
			}
			shown = true
		}
	}
	return shown
}

// Query only the two dependency locations used by the existing notice. The
// link and its target come from the frozen tree even if the checkout changes.
func capturedExecDependencyLinks(ctx context.Context, capture *execCapture, folders []string) (linked []string, external bool) {
	if capture.Tree == "" || capture.Storage == "" {
		return nil, false
	}
	private := filepath.Join(capture.Storage, "snapshot.git")
	for _, folder := range folders {
		path := filepath.ToSlash(filepath.Join(folder, "node_modules"))
		entry, err := execGit(ctx, capture.Storage, private, nil, "--literal-pathspecs", "ls-tree", "-z", capture.Tree, "--", path)
		if err != nil || ctx.Err() != nil {
			return linked, false
		}
		header, name, ok := strings.Cut(entry, "\t")
		fields := strings.Fields(header)
		if !ok || name != path+"\x00" || len(fields) != 3 || fields[0] != "120000" || fields[1] != "blob" {
			continue
		}
		linked = append(linked, path)
		target, err := execGit(ctx, capture.Storage, private, nil, "cat-file", "blob", fields[2])
		if err == nil && ctx.Err() == nil && execDependencyTargetOutside(capture.localRoot, filepath.FromSlash(path), target) {
			external = true
		}
	}
	return linked, external
}

// Only lexical escapes are evidence that the snapshot cannot carry a target.
// A parent traversal after a named component could traverse a symlink, so
// leave such targets alone. Never resolve or inspect the external target.
func execDependencyTargetOutside(root, link, target string) bool {
	if target == "" || strings.ContainsRune(target, 0) {
		return false
	}
	volume := filepath.VolumeName(target)
	if volume != "" && !filepath.IsAbs(target) {
		return false
	}
	named := false
	for _, component := range strings.Split(filepath.ToSlash(strings.TrimPrefix(target, volume)), "/") {
		switch component {
		case "", ".":
		case "..":
			if named {
				return false
			}
		default:
			named = true
		}
	}
	if !filepath.IsAbs(target) {
		// A rooted but volume-relative path is ambiguous on Windows.
		if os.IsPathSeparator(target[0]) {
			return false
		}
		target = filepath.Join(root, filepath.Dir(link), target)
	}
	rel, err := filepath.Rel(root, target)
	return err == nil && (rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)))
}

func writeExecIgnoredFoldersNotice(ctx context.Context, stderr io.Writer, capture *execCapture, folders, linked []string) bool {
	var candidates []string
	for _, folder := range folders {
		for _, name := range []string{"node_modules", ".venv"} {
			path := filepath.Join(folder, name)
			// A captured link is already present in the tree. Avoid dereferencing
			// it just to discover that it cannot be an omitted folder.
			if slices.Contains(linked, filepath.ToSlash(path)) {
				continue
			}
			if info, err := os.Stat(filepath.Join(capture.localRoot, path)); err == nil && info.IsDir() {
				candidates = append(candidates, filepath.ToSlash(path))
			}
		}
	}
	if len(candidates) == 0 {
		return false
	}
	// Query the frozen tree, not the folder's ignore rule: rules such as
	// node_modules/* omit its contents without ignoring the folder itself.
	// Look up each candidate alone: overlapping pathspecs make ls-tree descend
	// into the parent instead of returning the parent's own entry.
	var absent []string
	for _, path := range candidates {
		included, err := execGit(ctx, capture.localRoot, filepath.Join(capture.Storage, "snapshot.git"), nil, "--literal-pathspecs", "ls-tree", "--name-only", "-z", capture.Tree, "--", path)
		if err != nil || ctx.Err() != nil {
			return false
		}
		if included == "" {
			absent = append(absent, path)
		}
	}
	if len(absent) == 0 {
		return false
	}
	// Require ignored content too, so an empty, unignored directory does not
	// produce an ignored-dependency notice. Git summarizes ignored directories.
	args := append([]string{"--literal-pathspecs", "ls-files", "--others", "--ignored", "--exclude-standard", "--directory", "-z", "--"}, absent...)
	ignored, err := execGit(ctx, capture.localRoot, "", nil, args...)
	if err != nil || ctx.Err() != nil {
		return false
	}
	ignoredPaths := strings.Split(ignored, "\x00")
	var paths []string
	var kinds []string
	for _, path := range absent {
		for _, ignoredPath := range ignoredPaths {
			if strings.TrimSuffix(ignoredPath, "/") == path || strings.HasPrefix(ignoredPath, path+"/") {
				paths = append(paths, fmt.Sprintf("%q", path))
				if kind := filepath.Base(path); !slices.Contains(kinds, kind) {
					kinds = append(kinds, kind)
				}
				break
			}
		}
	}
	if len(paths) == 0 {
		return false
	}
	if _, err := fmt.Fprintf(stderr, "wefty: ignored dependency folders %s will not be present in the run; install dependencies inside the command, for example: wefty exec -- sh -c 'npm ci && npm test' (Node.js) or wefty exec -- sh -c 'uv sync && uv run pytest' (Python).\n", strings.Join(paths, ", ")); err != nil {
		return false
	}
	capture.noticedDependencies = append(capture.noticedDependencies, kinds...)
	return true
}
