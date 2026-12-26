#!/usr/bin/env bash
# One hosted macOS segment. Ordinary test failures are reported as an output;
# an unsafe transition to the next segment fails the step itself.
set -euo pipefail

test "$GITHUB_ACTIONS" = true
test "$RUNNER_ENVIRONMENT" = github-hosted
test "$RUNNER_OS" = macOS
test -z "${WEFTY_EXEC_TEMP_ROOT:-}"
test "$(pwd -P)" = "$(cd "$GITHUB_WORKSPACE" && pwd -P)"
test "$(git rev-parse HEAD)" = "$GITHUB_SHA"
checkout_state=$(git status --porcelain --untracked-files=all --ignored)
if [ -n "$checkout_state" ]; then
  echo '::error::macOS segment requires a clean checkout.' >&2
  printf '%s\n' "$checkout_state" >&2
  exit 1
fi
test "$#" -gt 0

# Resolve the same paths setup-go configured before changing HOME, as the
# agent TestMain does for its fake home. Reuse compilation and module caches,
# but expire test results so a previous segment cannot stand in for execution.
for key in GOCACHE GOMODCACHE GOPATH GOENV; do
  value=$(go env "$key")
  test -n "$value"
  export "$key=$value"
done
go clean -testcache

# Keep paths short for Darwin Unix sockets. TestMain still owns its per-package
# profiles, SQLite stores, exec allocations and other fixtures under these
# directories; no global WEFTY_EXEC_TEMP_ROOT is supplied to parallel packages.
root=$(mktemp -d /tmp/wefty-ci.XXXXXX)
root=$(cd "$root" && pwd -P)
mkdir -m 700 "$root/home" "$root/tmp"
export HOME="$root/home" TMPDIR="$root/tmp"
for key in XDG_CONFIG_HOME XDG_CACHE_HOME XDG_STATE_HOME XDG_DATA_HOME XDG_RUNTIME_DIR GOTMPDIR; do
  if [ -n "${!key-}" ]; then
    mkdir -m 700 "$root/$key"
    export "$key=$root/$key"
  fi
done

# A test timeout or broken cleanup can leave detached helpers on the runner.
# Compare this account's processes by PID/start time, including helpers that
# scrub their environment or leave the original process group. Unknown new
# processes are an infrastructure failure; never kill them by name or PID.
# macOS also starts its own services meanwhile. The classifier drops only those
# proven to be outside this segment; if it fails, every new process counts.
runner_user=$(id -un)
classifier=$(cd "$(dirname "$0")" && pwd -P)/contract-gate-macos-processes.py
test -f "$classifier"
snapshot() {
  LC_ALL=C ps -x -U "$runner_user" -o pid= -o lstart= -o comm= > "$root/processes.raw" &
  local ps_pid=$!
  wait "$ps_pid"
  awk -v self="$ps_pid" '$1 != self { $1 = $1; print }' "$root/processes.raw" | LC_ALL=C sort > "$1"
}
snapshot "$root/before"

status=0
"$@" || status=$?

# Allow a short grace period for helpers already exiting. If an orphan stays
# alive, leave its sandbox intact for hosted job teardown and stop the gate.
for attempt in 1 2 3 4 5 6; do
  snapshot "$root/after"
  LC_ALL=C comm -13 "$root/before" "$root/after" > "$root/new"
  if ! python3 -I -S -B "$classifier" < "$root/new" > "$root/remaining"; then
    cp "$root/new" "$root/remaining"
  fi
  if [ ! -s "$root/remaining" ]; then
    break
  fi
  if [ "$attempt" -eq 6 ]; then
    echo '::error::New processes remained after the macOS segment; cannot safely start another segment.' >&2
    cat "$root/remaining" >&2
    exit 1
  fi
  sleep 2
done

rm -rf -- "$root"
if [ "$status" -eq 0 ]; then
  printf 'result=success\n' >> "$GITHUB_OUTPUT"
else
  echo "::error::macOS test segment exited $status"
  printf 'result=failure\n' >> "$GITHUB_OUTPUT"
fi
