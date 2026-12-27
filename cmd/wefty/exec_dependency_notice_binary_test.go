package main

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestExecIgnoredDependencyNoticeFromRealBinary(t *testing.T) {
	binary := buildWefty(t)
	for _, jsonOutput := range []bool{false, true} {
		for _, fail := range []bool{false, true} {
			t.Run(fmt.Sprintf("json=%v/fail=%v", jsonOutput, fail), func(t *testing.T) {
				stack := newExecStack(t, execRealBinaryIdleLimit)
				repo := execTestRepo(t)
				writeExecFile(t, filepath.Join(repo, ".gitignore"), "node_modules/\n")
				writeExecFile(t, filepath.Join(repo, "node_modules/dependency"), "installed")
				t.Chdir(repo)
				args := []string{"--l1=" + stack.l1Address, "--l3=" + stack.l3Address, "--node-config=" + stack.clients.nodeConfigPath, "exec"}
				if jsonOutput {
					args = append(args, "--json")
				}
				command := "test ! -e node_modules || exit 42; printf dependency-test"
				wantCode, wantOutcome := 0, "pass"
				if fail {
					command += "; exit 1"
					wantCode, wantOutcome = exitRunFailed, "fail"
				}
				code, stdout, stderr := runPolishBinary(t, binary, append(args, "--", "/bin/sh", "-c", command)...)
				if code != wantCode || strings.Count(string(stderr), "wefty: ignored dependency folders") != 1 {
					t.Fatalf("exit=%d want=%d stdout=%s stderr=%s", code, wantCode, stdout, stderr)
				}
				if strings.Contains(string(stderr), "this checkout's node_modules") {
					t.Fatalf("failure repeated the dependency advisory: %s", stderr)
				}
				if jsonOutput {
					events := execModeEvents(t, string(stdout))
					finished := events[len(events)-1]
					if finished["outcome"] != wantOutcome {
						t.Fatalf("finished=%v stdout=%s", finished, stdout)
					}
				} else if string(stdout) != "dependency-test" {
					t.Fatalf("stdout=%q", stdout)
				}
				if strings.Contains(string(stdout), "ignored dependency folders") {
					t.Fatalf("notice leaked into stdout: %s", stdout)
				}
			})
		}
	}
}

func TestExecCapturedDependencyLinkNoticeFromRealBinary(t *testing.T) {
	binary := buildWefty(t)
	const advisory = "wefty: captured node_modules symlink has a relative target outside the repository; the target was not carried by this snapshot.\n"
	for _, jsonOutput := range []bool{false, true} {
		t.Run(fmt.Sprintf("json=%v", jsonOutput), func(t *testing.T) {
			stack := newExecStack(t, execRealBinaryIdleLimit)
			repo := execTestRepo(t)
			if err := os.Symlink("../synthetic-external-target", filepath.Join(repo, "node_modules")); err != nil {
				t.Fatal(err)
			}
			t.Chdir(repo)
			args := []string{"--l1=" + stack.l1Address, "--l3=" + stack.l3Address, "--node-config=" + stack.clients.nodeConfigPath, "exec"}
			if jsonOutput {
				args = append(args, "--json")
			}
			// Check the captured link itself, and never read its target.
			code, stdout, stderr := runPolishBinary(t, binary, append(args, "--", "/bin/sh", "-c", "test -L node_modules || exit 42; printf dependency-test")...)
			if code != 0 || strings.Count(string(stderr), advisory) != 1 {
				t.Fatalf("exit=%d stdout=%s stderr=%s", code, stdout, stderr)
			}
			for _, line := range strings.SplitAfter(string(stderr), "\n") {
				if strings.Contains(line, "captured node_modules symlink") && line != advisory {
					t.Fatalf("unexpected symlink advice: %q", line)
				}
			}
			if strings.Contains(string(stderr), "synthetic-external-target") || strings.Contains(string(stdout), "captured node_modules symlink") || strings.Contains(string(stderr), "ignored dependency folders") {
				t.Fatalf("unexpected dependency diagnostic: stdout=%q stderr=%q", stdout, stderr)
			}
			if !jsonOutput {
				if string(stdout) != "dependency-test" {
					t.Fatalf("stdout=%q", stdout)
				}
				return
			}
			events := execModeEvents(t, string(stdout))
			finished := events[len(events)-1]
			execModeFinished(t, finished)
			if finished["outcome"] != "pass" || finished["exit_code"] != float64(0) {
				t.Fatalf("finished=%v", finished)
			}
			var commandOutput strings.Builder
			for _, event := range events {
				if event["type"] == "output" && event["stream"] == "stdout" {
					commandOutput.WriteString(fmt.Sprint(event["text"]))
				}
			}
			if commandOutput.String() != "dependency-test" {
				t.Fatalf("command stdout=%q", commandOutput.String())
			}
		})
	}
}
