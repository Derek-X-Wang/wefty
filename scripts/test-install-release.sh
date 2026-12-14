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

mkdir -p "$WORK/prebuilt" "$WORK/archives" "$WORK/server/download/$TAG" "$WORK/install-cp" "$WORK/install-join" "$WORK/install-fail" "$WORK/install-rollback" "$WORK/install-downgrade"

sha256_file() {
	if command -v sha256sum >/dev/null 2>&1; then
		sha256sum "$1" | awk '{print $1}'
	else
		shasum -a 256 "$1" | awk '{print $1}'
	fi
}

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

go run ./scripts/release-tool verify \
	--dir "$WORK/server/download/$TAG" \
	--tag "$TAG" \
	--download-base-url "$BASE_URL" \
	--public-key-file "$WORK/test_key.pub" \
	--key-id "wefty-test-2026" \
	--allow-test-only >/dev/null

# Start a small test HTTP server supporting normal files, controlled loopback
# redirects, an untrusted redirect, and an oversized manifest endpoint.
cat > "$WORK/server.py" <<'EOF'
import http.server
import os
import sys

PORT = int(sys.argv[1])
ROOT = sys.argv[2]

class Handler(http.server.SimpleHTTPRequestHandler):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, directory=ROOT, **kwargs)
    def log_message(self, format, *args):
        pass
    def do_GET(self):
        if self.path.startswith("/redirect-evil/"):
            self.send_response(302)
            self.send_header("Location", "https://evil.example/payload")
            self.end_headers()
            return
        if self.path.startswith("/redirect-loopback/"):
            target = self.path.replace("/redirect-loopback/", "/download/", 1)
            self.send_response(302)
            self.send_header("Location", f"http://127.0.0.1:{PORT}{target}")
            self.end_headers()
            return
        if self.path.endswith("/oversized-manifest.json"):
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            # 300 KiB > 256 KiB cap (without Content-Length via chunked/close)
            self.wfile.write(b"a" * (300 * 1024))
            return
        super().do_GET()

http.server.ThreadingHTTPServer(("127.0.0.1", PORT), Handler).serve_forever()
EOF

python3 "$WORK/server.py" "$PORT" "$WORK/server" &
SERVER_PID="$!"

for _ in $(seq 1 30); do
	if curl -sf "${BASE_URL}/${TAG}/wefty-release-manifest.json" >/dev/null 2>&1; then
		break
	fi
	sleep 0.1
done

RENDERED_INSTALL="$WORK/server/download/$TAG/install.sh"

echo "[1/12] Happy path: control-plane role (all 4 binaries)"
WEFTY_TEST_ALLOW_TEST_ONLY=1 \
WEFTY_TEST_BASE_URL="$BASE_URL" \
	sh "$RENDERED_INSTALL" --role control-plane --install-dir "$WORK/install-cp"
for bin in wefty wefty-l1 wefty-l3 wefty-agent; do
	test -x "$WORK/install-cp/$bin"
	test "$("$WORK/install-cp/$bin" --version)" = "$TAG"
done

echo "[2/12] Happy path: join role (only wefty and wefty-agent; l1/l3 never extracted or installed)"
WEFTY_TEST_ALLOW_TEST_ONLY=1 \
WEFTY_TEST_BASE_URL="$BASE_URL" \
	sh "$RENDERED_INSTALL" --role join --install-dir "$WORK/install-join"
test -x "$WORK/install-join/wefty"
test -x "$WORK/install-join/wefty-agent"
test ! -e "$WORK/install-join/wefty-l1"
test ! -e "$WORK/install-join/wefty-l3"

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

echo "[3/12] Negative: unconfigured repo install.sh fails closed (no real keys yet)"
if sh "$REPO_ROOT/install.sh" --version v0.2.0 --install-dir "$WORK/install-fail" >/dev/null 2>&1; then
	echo "FAIL: unconfigured install.sh must fail closed" >&2
	exit 1
fi
assert_sentinel_unchanged

echo "[4/12] Negative: test_only manifest refused without WEFTY_TEST_ALLOW_TEST_ONLY=1"
if sh "$RENDERED_INSTALL" --install-dir "$WORK/install-fail" >/dev/null 2>&1; then
	echo "FAIL: production mode must refuse test_only manifest" >&2
	exit 1
fi
assert_sentinel_unchanged

echo "[5/12] Negative: tampered manifest fails signature verification before download/mutation"
cp "$WORK/server/download/$TAG/wefty-release-manifest.json" "$WORK/manifest.bak"
sed 's/"1.27.4"/"1.27.9"/' "$WORK/manifest.bak" > "$WORK/server/download/$TAG/wefty-release-manifest.json"
if WEFTY_TEST_ALLOW_TEST_ONLY=1 WEFTY_TEST_BASE_URL="$BASE_URL" \
	sh "$RENDERED_INSTALL" --install-dir "$WORK/install-fail" >/dev/null 2>&1; then
	echo "FAIL: tampered manifest must be rejected" >&2
	exit 1
fi
mv "$WORK/manifest.bak" "$WORK/server/download/$TAG/wefty-release-manifest.json"
assert_sentinel_unchanged

echo "[6/12] Negative: tampered tarball fails SHA-256 before extraction/mutation"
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

echo "[7/12] Negative: incompatible/old ssh-keygen fails closed with clear remediation"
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

echo "[8/12] Negative: wrong version (tag substitution) fails closed before mutation"
mkdir -p "$WORK/server/download/v0.0.0-test.2"
cp "$WORK/server/download/$TAG/wefty-release-manifest.json" "$WORK/server/download/v0.0.0-test.2/"
cp "$WORK/server/download/$TAG/wefty-release-manifest.json.sig" "$WORK/server/download/v0.0.0-test.2/"
if WEFTY_TEST_ALLOW_TEST_ONLY=1 WEFTY_TEST_BASE_URL="$BASE_URL" \
	sh "$RENDERED_INSTALL" --version v0.0.0-test.2 --install-dir "$WORK/install-fail" >/dev/null 2>&1; then
	echo "FAIL: tag substitution must be rejected" >&2
	exit 1
fi
assert_sentinel_unchanged

echo "[9/12] Negative: redirect to untrusted host blocked before connecting"
REDIRECT_OUT="$WORK/redirect_out.txt"
if WEFTY_TEST_ALLOW_TEST_ONLY=1 WEFTY_TEST_BASE_URL="http://127.0.0.1:${PORT}/redirect-evil" \
	sh "$RENDERED_INSTALL" --install-dir "$WORK/install-fail" >"$REDIRECT_OUT" 2>&1; then
	echo "FAIL: untrusted redirect must be blocked" >&2
	exit 1
fi
grep -q "untrusted host 'evil.example'" "$REDIRECT_OUT"
assert_sentinel_unchanged

echo "[10/12] Negative: oversized manifest (> 256 KiB) rejected by hard byte cap"
mkdir -p "$WORK/server/download/v0.0.0-test.99"
python3 -c "open('$WORK/server/download/v0.0.0-test.99/wefty-release-manifest.json', 'wb').write(b'x' * (300 * 1024))"
OVERSIZE_OUT="$WORK/oversize_out.txt"
if WEFTY_TEST_ALLOW_TEST_ONLY=1 WEFTY_TEST_BASE_URL="$BASE_URL" \
	sh "$RENDERED_INSTALL" --version v0.0.0-test.99 --install-dir "$WORK/install-fail" >"$OVERSIZE_OUT" 2>&1; then
	echo "FAIL: oversized manifest must be rejected" >&2
	exit 1
fi
grep -q "exceeded hard size limit" "$OVERSIZE_OUT"
assert_sentinel_unchanged

echo "[11/12] Anti-downgrade: preserves newer installed version unless --allow-downgrade is specified"
cat > "$WORK/install-downgrade/wefty" <<'EOF'
#!/bin/sh
if [ "$1" = "--version" ]; then echo "v0.2.0"; exit 0; fi
exit 0
EOF
chmod 755 "$WORK/install-downgrade/wefty"
DOWNGRADE_BEFORE="$(sha256_file "$WORK/install-downgrade/wefty")"
DOWNGRADE_OUT="$WORK/downgrade_out.txt"
if WEFTY_TEST_ALLOW_TEST_ONLY=1 WEFTY_TEST_BASE_URL="$BASE_URL" \
	sh "$RENDERED_INSTALL" --role join --install-dir "$WORK/install-downgrade" >"$DOWNGRADE_OUT" 2>&1; then
	echo "FAIL: downgrade without --allow-downgrade must be refused" >&2
	exit 1
fi
grep -q "refusing downgrade from installed v0.2.0" "$DOWNGRADE_OUT"
test "$(sha256_file "$WORK/install-downgrade/wefty")" = "$DOWNGRADE_BEFORE"
WEFTY_TEST_ALLOW_TEST_ONLY=1 WEFTY_TEST_BASE_URL="$BASE_URL" \
	sh "$RENDERED_INSTALL" --role join --allow-downgrade --install-dir "$WORK/install-downgrade" >/dev/null
test "$("$WORK/install-downgrade/wefty" --version)" = "$TAG"

echo "[12/12] Rollback: later replacement failure restores original install completely"
for bin in wefty wefty-l1 wefty-l3 wefty-agent; do
	printf '#!/bin/sh\necho v0.0.0-test.0\n' > "$WORK/install-rollback/$bin"
	chmod 755 "$WORK/install-rollback/$bin"
done
ORIG_WEFTY_SHA="$(sha256_file "$WORK/install-rollback/wefty")"
ORIG_L1_SHA="$(sha256_file "$WORK/install-rollback/wefty-l1")"
ROLLBACK_OUT="$WORK/rollback_out.txt"
if WEFTY_TEST_ALLOW_TEST_ONLY=1 WEFTY_TEST_BASE_URL="$BASE_URL" WEFTY_TEST_FAIL_REPLACE_BIN="wefty-l1" \
	sh "$RENDERED_INSTALL" --role control-plane --install-dir "$WORK/install-rollback" >"$ROLLBACK_OUT" 2>&1; then
	echo "FAIL: injected mid-replacement failure must exit non-zero" >&2
	exit 1
fi
grep -q "rolled back previous binaries" "$ROLLBACK_OUT"
test "$(sha256_file "$WORK/install-rollback/wefty")" = "$ORIG_WEFTY_SHA"
test "$(sha256_file "$WORK/install-rollback/wefty-l1")" = "$ORIG_L1_SHA"

echo "PASS: all 12 install.sh positive, negative, anti-downgrade, redirect, cap, and rollback checks passed."
