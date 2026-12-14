#!/bin/sh
# Wefty signed release bootstrap installer (macOS and Linux only; Windows unsupported).
#
# Trust & immutability boundary:
# - Downloads use fixed-version tag URLs (<base>/<tag>/<asset>), never floating
#   /releases/latest/download URLs.
# - A tag URL alone is NOT immutable: this script cryptographically verifies the
#   OpenSSH sshsig Ed25519 signature over wefty-release-manifest.json FIRST
#   (against embedded allowed_signers), validates repo/tag/version/target/URL,
#   enforces per-hop HTTPS redirect host allowlists and hard download/decompression
#   size caps, and verifies exact archive and inner binary SHA-256 hashes BEFORE
#   extracting or installing. Server-side tag immutability relies on GitHub tag
#   protection and immutable release rules configured in Gate 2.
# - Fail-closed verifier requirement: requires OpenSSH ssh-keygen >= 8.2 with
#   `-Y verify` support. No unsigned fallback and no implicit source build fallback.
set -eu

WEFTY_REPO="Derek-X-Wang/wefty"
WEFTY_NAMESPACE="wefty-release-manifest-v1"
WEFTY_DEFAULT_VERSION=""
WEFTY_DEFAULT_BASE_URL="https://github.com/Derek-X-Wang/wefty/releases/download"

MAX_MANIFEST_BYTES=262144        # 256 KiB
MAX_SIG_BYTES=16384              # 16 KiB
MAX_ARCHIVE_BYTES=268435456      # 256 MiB compressed
MAX_DECOMPRESSED_BYTES=536870912 # 512 MiB decompressed tar
MAX_ENTRY_BYTES=268435456        # 256 MiB single tar entry
MAX_REDIRECTS=5

WEFTY_VERSION="${WEFTY_VERSION:-$WEFTY_DEFAULT_VERSION}"
WEFTY_ROLE="${WEFTY_ROLE:-all}"
WEFTY_INSTALL_DIR="${WEFTY_INSTALL_DIR:-$HOME/.local/bin}"
ALLOW_DOWNGRADE=0

usage() {
	cat <<'EOF'
Usage: install.sh [--version TAG] [--role all|control-plane|join] [--install-dir DIR] [--allow-downgrade]

Installs verified, signed Wefty release binaries for macOS or Linux (arm64/amd64).
Windows is not supported. Refuses downgrades unless --allow-downgrade is specified.
Never falls back to unsigned downloads or source builds.
EOF
}

fail() {
	printf 'wefty install error: %s\n' "$*" >&2
	exit 1
}

while [ "$#" -gt 0 ]; do
	case "$1" in
		--version)
			[ "$#" -ge 2 ] || fail "--version requires a value"
			WEFTY_VERSION="$2"
			shift 2
			;;
		--version=*)
			WEFTY_VERSION="${1#--version=}"
			shift
			;;
		--role)
			[ "$#" -ge 2 ] || fail "--role requires a value"
			WEFTY_ROLE="$2"
			shift 2
			;;
		--role=*)
			WEFTY_ROLE="${1#--role=}"
			shift
			;;
		--install-dir)
			[ "$#" -ge 2 ] || fail "--install-dir requires a value"
			WEFTY_INSTALL_DIR="$2"
			shift 2
			;;
		--install-dir=*)
			WEFTY_INSTALL_DIR="${1#--install-dir=}"
			shift
			;;
		--allow-downgrade)
			ALLOW_DOWNGRADE=1
			shift
			;;
		-h|--help)
			usage
			exit 0
			;;
		*)
			fail "unknown argument: $1"
			;;
	esac
done

case "$WEFTY_ROLE" in
	all|control-plane)
		ROLE_BINARIES="wefty wefty-l1 wefty-l3 wefty-agent"
		;;
	join)
		ROLE_BINARIES="wefty wefty-agent"
		;;
	*)
		fail "unsupported --role '$WEFTY_ROLE' (expected all, control-plane, or join)"
		;;
esac

# 1. Platform validation (macOS and Linux arm64/amd64 only; exclude Windows).
RAW_OS="$(uname -s 2>/dev/null || echo unknown)"
RAW_ARCH="$(uname -m 2>/dev/null || echo unknown)"
case "$RAW_OS" in
	Darwin) GOOS="darwin" ;;
	Linux) GOOS="linux" ;;
	MINGW*|MSYS*|CYGWIN*|Windows_NT)
		fail "Windows is not supported by Wefty releases (supported: darwin/linux arm64/amd64)"
		;;
	*)
		fail "unsupported operating system '$RAW_OS' (supported: Darwin, Linux)"
		;;
esac
case "$RAW_ARCH" in
	arm64|aarch64) GOARCH="arm64" ;;
	x86_64|amd64) GOARCH="amd64" ;;
	*)
		fail "unsupported architecture '$RAW_ARCH' (supported: arm64, amd64)"
		;;
esac
PLATFORM="${GOOS}/${GOARCH}"

# 2. Validate required POSIX tools and minimum supported verifier (OpenSSH ssh-keygen -Y verify).
command -v curl >/dev/null 2>&1 || fail "curl is required"
command -v tar >/dev/null 2>&1 || fail "tar is required"
command -v gzip >/dev/null 2>&1 || fail "gzip is required"
command -v dd >/dev/null 2>&1 || fail "dd is required"
command -v awk >/dev/null 2>&1 || fail "awk is required"

if command -v sha256sum >/dev/null 2>&1; then
	SHA256_CMD="sha256sum"
elif command -v shasum >/dev/null 2>&1; then
	SHA256_CMD="shasum -a 256"
else
	fail "sha256sum or shasum is required to verify SHA-256 digests"
fi

check_ssh_verifier() {
	if ! command -v ssh-keygen >/dev/null 2>&1; then
		cat >&2 <<'EOF'
wefty install error: OpenSSH `ssh-keygen` (>= 8.2 with `-Y verify`) is not installed.
Fail-closed refusal: Wefty will not skip signature verification or fall back to building from source.
Remediation:
  - Debian/Ubuntu: install `openssh-client` (OpenSSH >= 8.2), then rerun install.sh.
  - Compatibility path (air-gapped or older OpenSSH): verify wefty-release-manifest.json,
    wefty-release-manifest.json.sig, and the platform tarball on another trusted machine with
    OpenSSH >= 8.2 (or an existing wefty binary), transfer the verified tarball, and run `wefty setup`.
EOF
		exit 1
	fi
	probe_out="$(ssh-keygen -Y 2>&1 || true)"
	if ! printf '%s\n' "$probe_out" | grep -q -- '-Y verify'; then
		cat >&2 <<'EOF'
wefty install error: installed `ssh-keygen` does not support `-Y verify` (requires OpenSSH >= 8.2).
Fail-closed refusal: Wefty will not skip signature verification or fall back to building from source.
Remediation:
  - Upgrade OpenSSH (`openssh-client` >= 8.2), then rerun install.sh.
  - Or verify the release manifest and tarball on a trusted host with OpenSSH >= 8.2,
    transfer the verified tarball, and run `wefty setup`.
EOF
		exit 1
	fi
}
check_ssh_verifier

# 3. Validate fixed version tag, SemVer anti-downgrade helper, and allowed-host URL validator.
ALLOW_TEST_ONLY="${WEFTY_TEST_ALLOW_TEST_ONLY:-0}"
[ -n "$WEFTY_VERSION" ] || fail "WEFTY_VERSION is required (pass --version vX.Y.Z; floating latest downloads are refused)"

is_valid_tag() {
	t="$1"
	if printf '%s\n' "$t" | grep -Eq '^v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)(-(alpha|beta|rc)\.(0|[1-9][0-9]*))?$'; then
		return 0
	fi
	if [ "$ALLOW_TEST_ONLY" = "1" ] && printf '%s\n' "$t" | grep -Eq '^v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)-test\.[0-9a-z]+$'; then
		return 0
	fi
	return 1
}
is_valid_tag "$WEFTY_VERSION" || fail "invalid release version tag '$WEFTY_VERSION'"

# compare_semver prints -1, 0, or 1 (a vs b) per SemVer 2.0.0 matching Go's CompareSemVer.
compare_semver() {
	awk -v a="$1" -v b="$2" '
	function parse(tag, out,    core, pre, parts, n) {
		sub(/^v/, "", tag)
		pre = ""
		if (index(tag, "-") > 0) {
			pre = substr(tag, index(tag, "-") + 1)
			core = substr(tag, 1, index(tag, "-") - 1)
		} else {
			core = tag
		}
		split(core, parts, ".")
		out["maj"] = parts[1] + 0
		out["min"] = parts[2] + 0
		out["pat"] = parts[3] + 0
		out["pre"] = pre
		if (pre == "") {
			out["rank"] = 99
			out["pnum"] = 0
			out["praw"] = ""
		} else {
			n = split(pre, parts, ".")
			if (parts[1] == "test") out["rank"] = 0
			else if (parts[1] == "alpha") out["rank"] = 1
			else if (parts[1] == "beta") out["rank"] = 2
			else if (parts[1] == "rc") out["rank"] = 3
			else out["rank"] = -1
			out["pnum"] = (n >= 2 && parts[2] ~ /^[0-9]+$/) ? (parts[2] + 0) : 0
			out["praw"] = pre
		}
	}
	BEGIN {
		parse(a, va)
		parse(b, vb)
		if (va["maj"] != vb["maj"]) { print (va["maj"] < vb["maj"] ? -1 : 1); exit }
		if (va["min"] != vb["min"]) { print (va["min"] < vb["min"] ? -1 : 1); exit }
		if (va["pat"] != vb["pat"]) { print (va["pat"] < vb["pat"] ? -1 : 1); exit }
		if (va["rank"] != vb["rank"]) { print (va["rank"] < vb["rank"] ? -1 : 1); exit }
		if (va["pnum"] != vb["pnum"]) { print (va["pnum"] < vb["pnum"] ? -1 : 1); exit }
		if (va["praw"] != vb["praw"]) { print (va["praw"] < vb["praw"] ? -1 : 1); exit }
		print 0
	}'
}

# Check currently installed version for anti-downgrade BEFORE downloading or mutating.
if [ -x "$WEFTY_INSTALL_DIR/wefty" ] && [ ! -L "$WEFTY_INSTALL_DIR/wefty" ]; then
	CURRENT_INSTALLED="$("$WEFTY_INSTALL_DIR/wefty" --version 2>/dev/null || true)"
	if [ -n "$CURRENT_INSTALLED" ] && is_valid_tag "$CURRENT_INSTALLED"; then
		SEMVER_CMP="$(compare_semver "$WEFTY_VERSION" "$CURRENT_INSTALLED")"
		if [ "$SEMVER_CMP" = "-1" ] && [ "$ALLOW_DOWNGRADE" != "1" ]; then
			fail "refusing downgrade from installed $CURRENT_INSTALLED to $WEFTY_VERSION (pass --allow-downgrade to override); existing installation untouched"
		fi
	fi
fi

# validate_url enforces the same host & scheme policy as Go's releaseverify.Client.ValidateURL.
validate_url() {
	u="$1"
	case "$u" in
		https://*)
			rest="${u#https://}"
			authority="${rest%%/*}"
			case "$authority" in
				*@*) fail "refusing URL with embedded credentials: $u" ;;
			esac
			host="$(printf '%s' "${authority%%:*}" | tr '[:upper:]' '[:lower:]')"
			case "$host" in
				github.com|objects.githubusercontent.com|release-assets.githubusercontent.com)
					return 0
					;;
				*)
					fail "refusing untrusted host '$host' in URL $u"
					;;
			esac
			;;
		http://*)
			[ "$ALLOW_TEST_ONLY" = "1" ] || fail "refusing non-HTTPS URL $u"
			rest="${u#http://}"
			authority="${rest%%/*}"
			case "$authority" in
				*@*) fail "refusing URL with embedded credentials: $u" ;;
			esac
			host="$(printf '%s' "${authority%%:*}" | tr '[:upper:]' '[:lower:]')"
			case "$host" in
				127.0.0.1|localhost)
					return 0
					;;
				*)
					fail "refusing untrusted non-loopback HTTP host '$host' in URL $u"
					;;
			esac
			;;
		*)
			fail "refusing unsupported URL scheme in $u"
			;;
	esac
}

BASE_URL="$WEFTY_DEFAULT_BASE_URL"
if [ -n "${WEFTY_TEST_BASE_URL:-}" ]; then
	[ "$ALLOW_TEST_ONLY" = "1" ] || fail "WEFTY_TEST_BASE_URL requires WEFTY_TEST_ALLOW_TEST_ONLY=1"
	BASE_URL="${WEFTY_TEST_BASE_URL%/}"
	validate_url "${BASE_URL}/probe"
fi

# 4. Prepare isolated staging workspace with automatic cleanup on exit/interrupt.
STAGE="$(mktemp -d "${TMPDIR:-/tmp}/wefty-install.XXXXXX")"
chmod 700 "$STAGE"
cleanup() {
	rm -rf "$STAGE"
}
trap cleanup EXIT INT TERM

SIGNERS_FILE="$STAGE/allowed_signers"
if [ -n "${WEFTY_TEST_ALLOWED_SIGNERS:-}" ]; then
	[ "$ALLOW_TEST_ONLY" = "1" ] || fail "WEFTY_TEST_ALLOWED_SIGNERS requires WEFTY_TEST_ALLOW_TEST_ONLY=1"
	[ -f "$WEFTY_TEST_ALLOWED_SIGNERS" ] || fail "WEFTY_TEST_ALLOWED_SIGNERS file not found"
	cp "$WEFTY_TEST_ALLOWED_SIGNERS" "$SIGNERS_FILE"
else
	cat <<'EOF' > "$SIGNERS_FILE"
# BEGIN WEFTY ALLOWED SIGNERS
# END WEFTY ALLOWED SIGNERS
EOF
fi

if ! grep -Eq '^[[:space:]]*[^#[:space:]]' "$SIGNERS_FILE"; then
	fail "no trusted release signing keys are embedded in this install.sh (fail-closed until Gate 2 key setup)"
fi

# fetch_url performs bounded downloads WITHOUT curl --location, validating every
# redirect hop against validate_url and enforcing a hard byte cap independent of
# Content-Length.
fetch_url() {
	cur_url="$1"
	dest="$2"
	max_bytes="$3"
	hops=0
	cap_blocks=$(( (max_bytes / 1024) + 2 ))

	while [ "$hops" -le "$MAX_REDIRECTS" ]; do
		validate_url "$cur_url"
		case "$cur_url" in
			https://*) proto_flags="--proto =https --tlsv1.2" ;;
			http://*) proto_flags="--proto =http" ;;
			*) fail "unsupported scheme for $cur_url" ;;
		esac

		hdr_file="$STAGE/resp.headers.$$.$hops"
		rc_file="$STAGE/curl.rc.$$.$hops"
		rm -f "$dest" "$hdr_file" "$rc_file"

		# Stream through dd for a hard byte cap even on chunked responses.
		# shellcheck disable=SC2086
		(
			curl $proto_flags --silent --show-error --connect-timeout 15 --max-time 120 \
				-D "$hdr_file" -o - "$cur_url"
			printf '%s\n' "$?" > "$rc_file"
		) | dd bs=1024 count="$cap_blocks" 2>/dev/null > "$dest"

		curl_rc="$(cat "$rc_file" 2>/dev/null || echo 1)"
		status="$(awk 'NR==1 { print $2; exit }' "$hdr_file" 2>/dev/null | tr -d '\r')"

		case "$status" in
			301|302|303|307|308)
				loc="$(awk 'tolower($0) ~ /^location:[[:space:]]*/ { sub(/^[^:]*:[[:space:]]*/, ""); sub(/\r$/, ""); print; exit }' "$hdr_file")"
				[ -n "$loc" ] || fail "redirect HTTP $status from $cur_url lacked Location header"
				cur_url="$loc"
				hops=$((hops + 1))
				continue
				;;
			200)
				got_bytes="$(wc -c < "$dest" | tr -d '[:space:]')"
				if [ "$got_bytes" -gt "$max_bytes" ]; then
					rm -f "$dest"
					fail "download from $cur_url exceeded hard size limit of $max_bytes bytes"
				fi
				# Exit 23 (write error) only occurs if dd truncated an oversized stream,
				# which is caught above; any non-zero curl exit with <= max_bytes is an error.
				[ "$curl_rc" = "0" ] || fail "curl failed (exit $curl_rc) fetching $cur_url"
				return 0
				;;
			*)
				fail "HTTP ${status:-unknown} from $cur_url (curl exit $curl_rc)"
				;;
		esac
	done
	fail "too many redirects (max $MAX_REDIRECTS) fetching $1"
}

sha256_file() {
	$SHA256_CMD "$1" | awk '{print $1}'
}

MANIFEST_URL="${BASE_URL}/${WEFTY_VERSION}/wefty-release-manifest.json"
SIG_URL="${BASE_URL}/${WEFTY_VERSION}/wefty-release-manifest.json.sig"
MANIFEST_FILE="$STAGE/wefty-release-manifest.json"
SIG_FILE="$STAGE/wefty-release-manifest.json.sig"

# 5. Fetch manifest + detached signature and verify cryptographically BEFORE any binary download.
fetch_url "$MANIFEST_URL" "$MANIFEST_FILE" "$MAX_MANIFEST_BYTES"
fetch_url "$SIG_URL" "$SIG_FILE" "$MAX_SIG_BYTES"

# Extract top-level canonical JSON fields with POSIX awk (no jq required).
manifest_top_str() {
	key="$1"
	awk -v k="\"$key\"" '
		/^  "[^"]+": "/ {
			if (index($0, "  " k ": \"") == 1) {
				val = substr($0, length("  " k ": \"") + 1)
				sub(/",?[[:space:]]*$/, "", val)
				print val
				exit
			}
		}
	' "$MANIFEST_FILE"
}

manifest_top_raw() {
	key="$1"
	awk -v k="\"$key\"" '
		/^  "[^"]+": / {
			if (index($0, "  " k ": ") == 1) {
				val = substr($0, length("  " k ": ") + 1)
				sub(/,?[[:space:]]*$/, "", val)
				print val
				exit
			}
		}
	' "$MANIFEST_FILE"
}

M_SCHEMA="$(manifest_top_raw schema_version)"
M_REPO="$(manifest_top_str repo)"
M_TAG="$(manifest_top_str tag)"
M_VERSION="$(manifest_top_str version)"
M_KEY_ID="$(manifest_top_str key_id)"
M_TEST_ONLY="$(manifest_top_raw test_only)"

[ -n "$M_KEY_ID" ] || fail "release manifest missing key_id"

ssh-keygen -Y verify \
	-f "$SIGNERS_FILE" \
	-I "$M_KEY_ID" \
	-n "$WEFTY_NAMESPACE" \
	-s "$SIG_FILE" < "$MANIFEST_FILE" >/dev/null 2>&1 \
	|| fail "release manifest SSHSIG verification failed for key_id '$M_KEY_ID'; existing installation untouched"

[ "$M_SCHEMA" = "1" ] || fail "unsupported manifest schema_version '$M_SCHEMA'"
[ "$M_REPO" = "$WEFTY_REPO" ] || fail "manifest repo '$M_REPO' does not match '$WEFTY_REPO'"
[ "$M_TAG" = "$WEFTY_VERSION" ] || fail "manifest tag '$M_TAG' does not match requested version '$WEFTY_VERSION'"
[ "$M_VERSION" = "$WEFTY_VERSION" ] || fail "manifest version '$M_VERSION' does not match requested version '$WEFTY_VERSION'"
if [ "$M_TEST_ONLY" = "true" ] && [ "$ALLOW_TEST_ONLY" != "1" ]; then
	fail "refusing test_only release manifest in production mode"
fi
[ "$M_TEST_ONLY" = "false" ] || [ "$M_TEST_ONLY" = "true" ] || fail "invalid manifest test_only field '$M_TEST_ONLY'"

# Extract target platform section from canonical indented JSON.
TARGET_BLOCK="$STAGE/target.json"
awk -v plat="    \"$PLATFORM\": {" '
	$0 == plat { in_block = 1; next }
	in_block && /^    \}/ { exit }
	in_block { print }
' "$MANIFEST_FILE" > "$TARGET_BLOCK"

[ -s "$TARGET_BLOCK" ] || fail "signed release manifest has no target entry for $PLATFORM"

target_str() {
	key="$1"
	awk -v k="\"$key\"" '
		/^      "[^"]+": "/ {
			if (index($0, "      " k ": \"") == 1) {
				val = substr($0, length("      " k ": \"") + 1)
				sub(/",?[[:space:]]*$/, "", val)
				print val
				exit
			}
		}
	' "$TARGET_BLOCK"
}

target_raw() {
	key="$1"
	awk -v k="\"$key\"" '
		/^      "[^"]+": / {
			if (index($0, "      " k ": ") == 1) {
				val = substr($0, length("      " k ": ") + 1)
				sub(/,?[[:space:]]*$/, "", val)
				print val
				exit
			}
		}
	' "$TARGET_BLOCK"
}

target_bin_sha256() {
	bin="$1"
	awk -v hdr="        \"$bin\": {" '
		$0 == hdr { in_bin = 1; next }
		in_bin && /^        \}/ { exit }
		in_bin && /^          "sha256": "/ {
			val = substr($0, length("          \"sha256\": \"") + 1)
			sub(/",?[[:space:]]*$/, "", val)
			print val
			exit
		}
	' "$TARGET_BLOCK"
}

manifest_skill_sha256() {
	awk '
		$0 == "    \"skills/wefty/SKILL.md\": {" { in_skill = 1; next }
		in_skill && /^    \}/ { exit }
		in_skill && /^      "sha256": "/ {
			val = substr($0, length("      \"sha256\": \"") + 1)
			sub(/",?[[:space:]]*$/, "", val)
			print val
			exit
		}
	' "$MANIFEST_FILE"
}

EXPECTED_ARCHIVE="wefty_${WEFTY_VERSION}_${GOOS}_${GOARCH}.tar.gz"
EXPECTED_URL="${BASE_URL}/${WEFTY_VERSION}/${EXPECTED_ARCHIVE}"

T_ARCHIVE="$(target_str archive)"
T_URL="$(target_str url)"
T_SHA256="$(target_str sha256)"
T_SIZE="$(target_raw size)"
T_NOTARIZED="$(target_raw apple_notarized)"
T_TEAM_ID="$(target_str apple_team_id)"
SKILL_SHA256="$(manifest_skill_sha256)"

[ "$T_ARCHIVE" = "$EXPECTED_ARCHIVE" ] || fail "manifest archive '$T_ARCHIVE' does not match '$EXPECTED_ARCHIVE'"
[ "$T_URL" = "$EXPECTED_URL" ] || fail "manifest target URL '$T_URL' does not match fixed-version URL '$EXPECTED_URL'"
printf '%s\n' "$T_SHA256" | grep -Eq '^[0-9a-f]{64}$' || fail "invalid target sha256 in manifest"
printf '%s\n' "$T_SIZE" | grep -Eq '^[1-9][0-9]*$' || fail "invalid target size in manifest"
[ "$T_SIZE" -le "$MAX_ARCHIVE_BYTES" ] || fail "manifest target size $T_SIZE exceeds hard cap of $MAX_ARCHIVE_BYTES bytes"
printf '%s\n' "$SKILL_SHA256" | grep -Eq '^[0-9a-f]{64}$' || fail "invalid skill sha256 in manifest"

# 6. Download platform tarball with hard size cap and verify exact size + SHA-256 BEFORE decompressing.
ARCHIVE_FILE="$STAGE/$EXPECTED_ARCHIVE"
fetch_url "$T_URL" "$ARCHIVE_FILE" "$T_SIZE"

ACTUAL_SIZE="$(wc -c < "$ARCHIVE_FILE" | tr -d '[:space:]')"
[ "$ACTUAL_SIZE" = "$T_SIZE" ] || fail "archive size mismatch (got $ACTUAL_SIZE, want $T_SIZE); existing installation untouched"

ACTUAL_SHA256="$(sha256_file "$ARCHIVE_FILE")"
[ "$ACTUAL_SHA256" = "$T_SHA256" ] || fail "archive SHA-256 mismatch (got $ACTUAL_SHA256, want $T_SHA256); existing installation untouched"

# 7. Bounded decompression (anti gzip-bomb) into confined staging file before inspecting tar.
DECOMPRESSED_TAR="$STAGE/release.tar"
GZIP_RC_FILE="$STAGE/gzip.rc"
DECOMP_MB=$(( (MAX_DECOMPRESSED_BYTES / 1048576) + 1 ))
(
	gzip -dc "$ARCHIVE_FILE"
	printf '%s\n' "$?" > "$GZIP_RC_FILE"
) | dd bs=1048576 count="$DECOMP_MB" 2>/dev/null > "$DECOMPRESSED_TAR"

DECOMP_SIZE="$(wc -c < "$DECOMPRESSED_TAR" | tr -d '[:space:]')"
if [ "$DECOMP_SIZE" -gt "$MAX_DECOMPRESSED_BYTES" ]; then
	fail "decompressed archive exceeded hard limit of $MAX_DECOMPRESSED_BYTES bytes; existing installation untouched"
fi
GZIP_RC="$(cat "$GZIP_RC_FILE" 2>/dev/null || echo 1)"
[ "$GZIP_RC" = "0" ] || fail "gzip decompression failed (exit $GZIP_RC); existing installation untouched"

# 8. Inspect full tar listing BEFORE extraction: refuse unsafe paths, links, duplicates, or oversized entries.
TAR_LIST="$STAGE/tar_list.txt"
TAR_VERBOSE="$STAGE/tar_verbose.txt"
tar -tf "$DECOMPRESSED_TAR" > "$TAR_LIST" || fail "failed to list release archive"
tar -tvf "$DECOMPRESSED_TAR" > "$TAR_VERBOSE" || fail "failed to inspect release archive metadata"

if awk '{ c = substr($1, 1, 1); if (c != "-" && c != "d") exit 1 }' "$TAR_VERBOSE"; then
	:
else
	fail "unsafe archive contains symlink, hardlink, or special file; existing installation untouched"
fi

awk '
	{
		p = $0
		sub(/\/$/, "", p)
		if (p == "" || p ~ /^\// || p ~ /(^|\/)\.\.(\/|$)/ || p ~ /^\.\// || index(p, "\\") > 0) {
			exit 2
		}
		if (seen[p]++) {
			exit 3
		}
		if (p != "bin" && p != "skills" && p != "skills/wefty" &&
		    p != "bin/wefty" && p != "bin/wefty-l1" && p != "bin/wefty-l3" && p != "bin/wefty-agent" &&
		    p != "skills/wefty/SKILL.md" && p != "LICENSE" && p != "README.md") {
			exit 4
		}
	}
' "$TAR_LIST" || fail "unsafe archive contains disallowed, traversal, or duplicate path; existing installation untouched"

# 9. Role-selective extraction into confined staging directory (join NEVER extracts l1/l3).
EXTRACT_DIR="$STAGE/extracted"
mkdir -p "$EXTRACT_DIR"
chmod 700 "$EXTRACT_DIR"

case "$WEFTY_ROLE" in
	join)
		tar -xf "$DECOMPRESSED_TAR" -C "$EXTRACT_DIR" skills/wefty/SKILL.md bin/wefty bin/wefty-agent \
			|| fail "failed to extract join role files from verified archive"
		if [ -e "$EXTRACT_DIR/bin/wefty-l1" ] || [ -e "$EXTRACT_DIR/bin/wefty-l3" ]; then
			fail "join extraction unexpectedly produced control-plane binaries"
		fi
		;;
	all|control-plane)
		tar -xf "$DECOMPRESSED_TAR" -C "$EXTRACT_DIR" skills/wefty/SKILL.md bin/wefty bin/wefty-l1 bin/wefty-l3 bin/wefty-agent \
			|| fail "failed to extract verified archive"
		;;
esac

[ -f "$EXTRACT_DIR/skills/wefty/SKILL.md" ] || fail "archive missing skills/wefty/SKILL.md"
GOT_SKILL_SHA="$(sha256_file "$EXTRACT_DIR/skills/wefty/SKILL.md")"
[ "$GOT_SKILL_SHA" = "$SKILL_SHA256" ] || fail "extracted skill SHA-256 mismatch; existing installation untouched"

for bin in $ROLE_BINARIES; do
	BIN_PATH="$EXTRACT_DIR/bin/$bin"
	[ -f "$BIN_PATH" ] || fail "archive missing required binary bin/$bin"
	BIN_BYTES="$(wc -c < "$BIN_PATH" | tr -d '[:space:]')"
	[ "$BIN_BYTES" -le "$MAX_ENTRY_BYTES" ] || fail "extracted binary $bin exceeds entry size cap"
	WANT_BIN_SHA="$(target_bin_sha256 "$bin")"
	printf '%s\n' "$WANT_BIN_SHA" | grep -Eq '^[0-9a-f]{64}$' || fail "manifest missing valid sha256 for binary $bin"
	GOT_BIN_SHA="$(sha256_file "$BIN_PATH")"
	[ "$GOT_BIN_SHA" = "$WANT_BIN_SHA" ] || fail "extracted binary $bin SHA-256 mismatch; existing installation untouched"
	chmod 755 "$BIN_PATH"

	if [ "$GOOS" = "darwin" ] && [ "$T_NOTARIZED" = "true" ]; then
		[ -n "$T_TEAM_ID" ] || fail "apple_notarized manifest missing apple_team_id"
		/usr/bin/codesign --verify --strict "$BIN_PATH" >/dev/null 2>&1 \
			|| fail "Apple codesign verification failed for $bin"
		GOT_TEAM="$(/usr/bin/codesign -dvv "$BIN_PATH" 2>&1 | awk -F= '/^TeamIdentifier=/{print $2; exit}')"
		[ "$GOT_TEAM" = "$T_TEAM_ID" ] || fail "Apple TeamIdentifier mismatch for $bin (got '$GOT_TEAM', want '$T_TEAM_ID')"
	fi

	REPORTED_VERSION="$("$BIN_PATH" --version 2>/dev/null || true)"
	[ "$REPORTED_VERSION" = "$WEFTY_VERSION" ] || fail "binary $bin reported version '$REPORTED_VERSION', want '$WEFTY_VERSION'; existing installation untouched"
done

# 10. Two-phase staged install with backup and automatic rollback on any replacement failure.
mkdir -p "$WEFTY_INSTALL_DIR"
BACKUP_DIR="$STAGE/backup"
mkdir -p "$BACKUP_DIR"
chmod 700 "$BACKUP_DIR"

STAGED_TEMPS=""
cleanup_staged_temps() {
	for tmp in $STAGED_TEMPS; do
		rm -f "$tmp" >/dev/null 2>&1 || true
	done
}

# Phase 1: back up every existing target binary and pre-stage all temp files on
# the destination filesystem BEFORE mutating any target binary.
for bin in $ROLE_BINARIES; do
	if [ -e "$WEFTY_INSTALL_DIR/$bin" ]; then
		[ -f "$WEFTY_INSTALL_DIR/$bin" ] && [ ! -L "$WEFTY_INSTALL_DIR/$bin" ] \
			|| { cleanup_staged_temps; fail "refusing to overwrite non-regular or symlinked target $WEFTY_INSTALL_DIR/$bin"; }
		cp -p "$WEFTY_INSTALL_DIR/$bin" "$BACKUP_DIR/$bin" \
			|| { cleanup_staged_temps; fail "failed to back up existing $WEFTY_INSTALL_DIR/$bin"; }
		: > "$BACKUP_DIR/$bin.existed"
	fi
	TMP_DEST="$WEFTY_INSTALL_DIR/.${bin}.wefty-new.$$"
	cp "$EXTRACT_DIR/bin/$bin" "$TMP_DEST" \
		|| { cleanup_staged_temps; fail "failed to stage $bin in $WEFTY_INSTALL_DIR; existing installation untouched"; }
	chmod 755 "$TMP_DEST" \
		|| { rm -f "$TMP_DEST"; cleanup_staged_temps; fail "failed to chmod staged $bin; existing installation untouched"; }
	STAGED_TEMPS="$STAGED_TEMPS $TMP_DEST"
done

# Phase 2: swap staged binaries into place; on ANY failure, restore all already-swapped
# binaries from backup so the original installation is preserved cleanly.
SWAPPED_BINS=""
rollback_install() {
	failed_bin="$1"
	cleanup_staged_temps
	for rbin in $SWAPPED_BINS; do
		if [ -f "$BACKUP_DIR/$rbin.existed" ]; then
			RESTORE_TMP="$WEFTY_INSTALL_DIR/.${rbin}.wefty-restore.$$"
			cp -p "$BACKUP_DIR/$rbin" "$RESTORE_TMP" && mv -f "$RESTORE_TMP" "$WEFTY_INSTALL_DIR/$rbin" || true
		else
			rm -f "$WEFTY_INSTALL_DIR/$rbin" || true
		fi
	done
	fail "replacement failed on $failed_bin; rolled back previous binaries to preserve original installation"
}

for bin in $ROLE_BINARIES; do
	TMP_DEST="$WEFTY_INSTALL_DIR/.${bin}.wefty-new.$$"
	if [ "$ALLOW_TEST_ONLY" = "1" ] && [ "${WEFTY_TEST_FAIL_REPLACE_BIN:-}" = "$bin" ]; then
		rollback_install "$bin"
	fi
	if ! mv -f "$TMP_DEST" "$WEFTY_INSTALL_DIR/$bin"; then
		rollback_install "$bin"
	fi
	SWAPPED_BINS="$SWAPPED_BINS $bin"
done

printf 'Installed Wefty %s (%s, role=%s, verified by %s) into %s\n' \
	"$WEFTY_VERSION" "$PLATFORM" "$WEFTY_ROLE" "$M_KEY_ID" "$WEFTY_INSTALL_DIR"
