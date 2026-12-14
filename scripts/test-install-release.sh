#!/usr/bin/env bash
# Isolated end-to-end verification of install.sh and release-tool using
# ephemeral test keys and a local loopback HTTP server. Zero secrets, zero
# GitHub writes, zero mutation of host $HOME or live Wefty installs.
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd -P)"
WORK="$(mktemp -d "${TMPDIR:-/tmp}/wefty-release-e2e.XXXXXX")"
SERVER_PID=""

cleanup() {
	if [ -n "$SERVER_PID" ]; then
		kill "$SERVER_PID" >/dev/null 2>&1 || true
		wait "$SERVER_PID" >/dev/null 2>&1 || true
	fi
	rm -rf "$WORK"
}
trap cleanup EXIT INT TERM

GOOS="$(go env GOOS)"
GOARCH="$(go env GOARCH)"
TAG="v0.0.0-test.1"
COMMIT="1111111111111111111111111111111111111111"

mkdir -p "$WORK/prebuilt" "$WORK/archives" "$WORK/server/download/$TAG" "$WORK/install-cp" "$WORK/install-join" "$WORK/install-fail"

# Build lightweight real binaries (or real Go binaries if WEFTY_E2E_REAL_BUILD=1).
if [ "${WEFTY_E2E_REAL_BUILD:-0}" = "1" ]; then
	go run ./scripts/release-tool build-target \
		--repo-root "$REPO_ROOT" \
		--tag "$TAG" \
		--commit "$COMMIT" \
		--goos "$GOOS" \
		--goarch "$GOARCH" \
		--allow-test-tag \
		--out-dir "$WORK/archives" >/dev/null
else
	# Build fast real Go binaries for the current host so Mach-O/ELF headers
	# AND --version checks are 100% genuine while running in seconds.
	mkdir -p "$WORK/stubcmd"
	cat > "$WORK/stubcmd/main.go" <<'EOF'
package main
import (
	"fmt"
	"os"
)
var version = "dev"
func main() {
	if len(os.Args) == 2 && os.Args[1] == "--version" {
		fmt.Println(version)
		return
	}
	os.Exit(1)
}
EOF
	for bin in wefty wefty-l1 wefty-l3 wefty-agent; do
		CGO_ENABLED=0 go build -trimpath -buildvcs=false \
			-ldflags="-s -w -buildid= -X main.version=$TAG" \
			-o "$WORK/prebuilt/$bin" "$WORK/stubcmd/main.go"
	done
	go run ./scripts/release-tool build-target \
		--repo-root "$REPO_ROOT" \
		--tag "$TAG" \
		--commit "$COMMIT" \
		--goos "$GOOS" \
		--goarch "$GOARCH" \
		--prebuilt-dir "$WORK/prebuilt" \
		--allow-test-tag \
		--out-dir "$WORK/archives" >/dev/null
fi

# Generate ephemeral OpenSSH Ed25519 keypair in isolated temp workspace.
ssh-keygen -q -t ed25519 -N "" -f "$WORK/test_key"

# Find a free loopback port and launch a minimal local file server.
PORT="$(python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1",0)); print(s.getsockname()[1]); s.close()')"
BASE_URL="http://127.0.0.1:${PORT}/download"

go run ./scripts/release-tool assemble \
	--repo-root "$REPO_ROOT" \
	--tag "$TAG" \
	--commit "$COMMIT" \
	--download-base-url "$BASE_URL" \
	--archives-dir "$WORK/archives" \
	--out-dir "$WORK/server/download/$TAG" \
	--key-id "wefty-test-2026" \
	--private-key-file "$WORK/test_key" \
	--test-only \
	--install-template "$REPO_ROOT/install.sh" >/dev/null

# Verify assembled release offline via Go release-tool verify.
go run ./scripts/release-tool verify \
	--dir "$WORK/server/download/$TAG" \
	--tag "$TAG" \
	--download-base-url "$BASE_URL" \
	--public-key-file "$WORK/test_key.pub" \
	--key-id "wefty-test-2026" \
	--allow-test-only >/dev/null

python3 -m http.server "$PORT" --bind 127.0.0.1 --directory "$WORK/server" >/dev/null 2>&1 &
SERVER_PID="$!"

# Wait until server responds.
for _ in $(seq 1 30); do
	if curl -sf "${BASE_URL}/${TAG}/wefty-release-manifest.json" >/dev/null 2>&1; then
		break
	fi
	sleep 0.1
done

RENDERED_INSTALL="$WORK/server/download/$TAG/install.sh"
SIGNERS="$WORK/server/download/$TAG/test-allowed-signers"

echo "[1/7] Happy path: control-plane role (all 4 binaries)"
WEFTY_TEST_ALLOW_TEST_ONLY=1 \
WEFTY_TEST_BASE_URL="$BASE_URL" \
	sh "$RENDERED_INSTALL" --role control-plane --install-dir "$WORK/install-cp"
for bin in wefty wefty-l1 wefty-l3 wefty-agent; do
	test -x "$WORK/install-cp/$bin"
	test "$("$WORK/install-cp/$bin" --version)" = "$TAG"
done

echo "[2/7] Happy path: join role (only wefty and wefty-agent; never l1/l3)"
WEFTY_TEST_ALLOW_TEST_ONLY=1 \
WEFTY_TEST_BASE_URL="$BASE_URL" \
	sh "$RENDERED_INSTALL" --role join --install-dir "$WORK/install-join"
test -x "$WORK/install-join/wefty"
test -x "$WORK/install-join/wefty-agent"
test ! -e "$WORK/install-join/wefty-l1"
test ! -e "$WORK/install-join/wefty-l3"

sha256_file() {
	if command -v sha256sum >/dev/null 2>&1; then
		sha256sum "$1" | awk '{print $1}'
	else
		shasum -a 256 "$1" | awk '{print $1}'
	fi
}

# Seed existing binary to prove zero mutation on every failure below.
printf 'sentinel-installed-binary\n' > "$WORK/install-fail/wefty"
chmod 755 "$WORK/install-fail/wefty"
SENTINEL_BEFORE="$(sha256_file "$WORK/install-fail/wefty")"

assert_sentinel_unchanged() {
	local after
	after="$(sha256_file "$WORK/install-fail/wefty")"
	if [ "$after" != "$SENTINEL_BEFORE" ]; then
		echo "FAIL: existing installation was mutated on failure!" >&2
		exit 1
	fi
}

echo "[3/7] Negative: unconfigured repo install.sh fails closed (no real keys yet)"
if sh "$REPO_ROOT/install.sh" --version v0.2.0 --install-dir "$WORK/install-fail" >/dev/null 2>&1; then
	echo "FAIL: unconfigured install.sh must fail closed" >&2
	exit 1
fi
assert_sentinel_unchanged

echo "[4/7] Negative: test_only manifest refused without WEFTY_TEST_ALLOW_TEST_ONLY=1"
if sh "$RENDERED_INSTALL" --install-dir "$WORK/install-fail" >/dev/null 2>&1; then
	echo "FAIL: production mode must refuse test_only manifest" >&2
	exit 1
fi
assert_sentinel_unchanged

echo "[5/7] Negative: tampered manifest fails signature verification before download/mutation"
cp "$WORK/server/download/$TAG/wefty-release-manifest.json" "$WORK/manifest.bak"
sed 's/"1.27.4"/"1.27.9"/' "$WORK/manifest.bak" > "$WORK/server/download/$TAG/wefty-release-manifest.json"
if WEFTY_TEST_ALLOW_TEST_ONLY=1 WEFTY_TEST_BASE_URL="$BASE_URL" \
	sh "$RENDERED_INSTALL" --install-dir "$WORK/install-fail" >/dev/null 2>&1; then
	echo "FAIL: tampered manifest must be rejected" >&2
	exit 1
fi
mv "$WORK/manifest.bak" "$WORK/server/download/$TAG/wefty-release-manifest.json"
assert_sentinel_unchanged

echo "[6/7] Negative: tampered tarball fails SHA-256 before extraction/mutation"
ARCHIVE="wefty_${TAG}_${GOOS}_${GOARCH}.tar.gz"
cp "$WORK/server/download/$TAG/$ARCHIVE" "$WORK/archive.bak"
printf 'corrupt' >> "$WORK/server/download/$TAG/$ARCHIVE"
if WEFTY_TEST_ALLOW_TEST_ONLY=1 WEFTY_TEST_BASE_URL="$BASE_URL" \
	sh "$RENDERED_INSTALL" --install-dir "$WORK/install-fail" >/dev/null 2>&1; then
	echo "FAIL: tampered tarball must be rejected" >&2
	exit 1
fi
mv "$WORK/archive.bak" "$WORK/server/download/$TAG/$ARCHIVE"
assert_sentinel_unchanged

echo "[7/7] Negative: incompatible/old ssh-keygen fails closed with clear remediation"
mkdir -p "$WORK/old-ssh-bin"
cat > "$WORK/old-ssh-bin/ssh-keygen" <<'EOF'
#!/bin/sh
echo "ssh-keygen: illegal option -- Y" >&2
exit 1
EOF
chmod 755 "$WORK/old-ssh-bin/ssh-keygen"
OLD_OUT="$WORK/old_ssh_out.txt"
if PATH="$WORK/old-ssh-bin:$PATH" WEFTY_TEST_ALLOW_TEST_ONLY=1 WEFTY_TEST_BASE_URL="$BASE_URL" \
	sh "$RENDERED_INSTALL" --install-dir "$WORK/install-fail" >"$OLD_OUT" 2>&1; then
	echo "FAIL: incompatible ssh-keygen must fail closed" >&2
	exit 1
fi
grep -q "does not support \`-Y verify\`" "$OLD_OUT"
assert_sentinel_unchanged

echo "[8/8] Negative: wrong version (tag substitution) fails closed before mutation"
mkdir -p "$WORK/server/download/v0.0.0-test.2"
cp "$WORK/server/download/$TAG/wefty-release-manifest.json" "$WORK/server/download/v0.0.0-test.2/"
cp "$WORK/server/download/$TAG/wefty-release-manifest.json.sig" "$WORK/server/download/v0.0.0-test.2/"
if WEFTY_TEST_ALLOW_TEST_ONLY=1 WEFTY_TEST_BASE_URL="$BASE_URL" \
	sh "$RENDERED_INSTALL" --version v0.0.0-test.2 --install-dir "$WORK/install-fail" >/dev/null 2>&1; then
	echo "FAIL: tag substitution must be rejected" >&2
	exit 1
fi
assert_sentinel_unchanged

echo "PASS: all 8 install.sh positive and negative checks passed with zero mutation on failure."
