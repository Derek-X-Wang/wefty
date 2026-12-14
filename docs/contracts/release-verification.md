# Signed release verification and update checks

This contract specifies how Wefty packages, verifies, installs, upgrades from,
and checks for signed GitHub Releases (`#1726`) without requiring a local Go
toolchain or Git checkout on target machines.

## Scope and supported platforms

Wefty v1 releases ship four Unix platform archives only:

- `darwin/arm64`
- `darwin/amd64`
- `linux/arm64`
- `linux/amd64`

Windows is explicitly excluded. All four Wefty product binaries depend on POSIX
primitives, Unix domain sockets, `flock`, and launchd/systemd service managers;
both packaging (`internal/releasepkg`) and verification (`internal/releaseverify`,
`install.sh`) refuse Windows targets fail-closed.

## Release asset matrix and role isolation

Each release tag `<tag>` (`vX.Y.Z` for stable, `vX.Y.Z-(alpha|beta|rc).N` for
prerelease) publishes:

1. Four deterministic `.tar.gz` platform archives:
   `wefty_<tag>_<os>_<arch>.tar.gz`, each containing only root-free regular
   files from the fixed allowlist:
   - `bin/wefty`
   - `bin/wefty-l1`
   - `bin/wefty-l3`
   - `bin/wefty-agent`
   - `skills/wefty/SKILL.md`
   - `LICENSE`
   - `README.md`
2. `wefty-release-manifest.json` — canonical schema-version-1 JSON manifest
   recording `repo`, `tag`, `version`, `commit` (40-hex), `channel`, `key_id`,
   `test_only`, skill SHA-256/size, and per-target archive URL, archive
   SHA-256/size, Apple notarization/Team ID metadata, and inner binary
   SHA-256/size digests.
3. `wefty-release-manifest.json.sig` — detached OpenSSH `sshsig` Ed25519
   signature (`PROTOCOL.sshsig` v1, namespace `wefty-release-manifest-v1`,
   hash algorithm `sha512`) over the exact raw UTF-8 bytes of
   `wefty-release-manifest.json`.
4. `SHA256SUMS` — sorted `<sha256>  <filename>` checksums for all four archives
   and `wefty-release-manifest.json`.
5. `install.sh` — POSIX `sh` bootstrap installer frozen to `<tag>` with the
   matching embedded `allowed_signers` public keys.

Role isolation is preserved during extraction and installation:

- `control-plane` and `legacy-plain` stage and install all four binaries
  (`wefty`, `wefty-l1`, `wefty-l3`, `wefty-agent`) plus `skills/wefty/SKILL.md`.
- `join` stages and installs only `wefty` and `wefty-agent` plus
  `skills/wefty/SKILL.md`; `wefty-l1` and `wefty-l3` are never extracted into
  staging or installed into `~/.local/bin`.

## Fixed-version URLs vs signed content vs immutable release mechanics

A release tag URL alone (`/releases/download/<tag>/<asset>`) is **not**
cryptographically immutable: anyone with repository write permission could
repoint an unprotected tag or replace assets in an unprotected release. Wefty
separates three distinct guarantees:

1. **Fixed-version addressing:** Downloads never use floating
   `/releases/latest/download/...` paths. When `--version` is omitted, discovery
   queries `https://api.github.com/repos/Derek-X-Wang/wefty/releases/latest`
   (strictly `api.github.com`, HTTPS-only, rejecting `draft` and `prerelease`),
   extracts a valid SemVer tag, and constructs fixed-version URLs under
   `https://github.com/Derek-X-Wang/wefty/releases/download/<tag>/...`. Every
   redirect hop is checked against the explicit allowlist (`github.com`,
   `objects.githubusercontent.com`, `release-assets.githubusercontent.com`).
2. **Cryptographically signed content:** Before downloading or extracting any
   archive, the verifier checks the OpenSSH `sshsig` Ed25519 signature over the
   exact manifest bytes against compiled-in `TrustedKeys` (or `install.sh`'s
   embedded `allowed_signers`), validates `repo`, `tag`, `version`, `channel`,
   `commit`, `test_only == false`, anti-rollback SemVer precedence, and exact
   target URL, then verifies the tarball's exact byte size and SHA-256, then
   verifies every extracted binary and skill SHA-256, executable header
   (Mach-O on darwin, ELF on linux), macOS `codesign --verify --strict` +
   `TeamIdentifier` (when `apple_notarized: true`), and `--version` output.
3. **Server-side tag and release immutability (Gate 2):** Tag protection
   rulesets on `v*` (forbidding tag deletion and force-push) and immutable
   GitHub Release settings are configured by the owner in Gate 2 before any
   production release is tagged.

## Verify-before-extract, archive safety, and interrupted upgrades

Every verification failure occurs inside a private temporary staging directory
(`0700`) before admission drain or installed-file writes:

- Tarballs are size- and SHA-256-verified before decompression.
- Confined extraction (`os.OpenRoot` in Go; pre-extract listing audit in
  `install.sh`) rejects symlinks, hardlinks, device nodes, FIFOs, `..`
  traversals, absolute paths, backslashes, duplicate entries, decompression
  bombs, and any path outside the fixed allowlist.
- Stale `.upgrade-*` staging directories left by an interrupted download or
  extraction are removed under setup's exclusive installation lock before the
  next upgrade begins.
- Any verification failure removes the staging directory, leaves installed
  binaries, receipts, skills, services, and databases completely untouched, and
  **never** implicitly falls back to unsigned downloads or building from source.

## Bootstrap verifier environment and fail-closed compatibility path

`install.sh` requires OpenSSH `ssh-keygen` >= 8.2 supporting `-Y verify`
(pre-installed on macOS 12+ and standard on Ubuntu 20.04+ / Debian 11+ with
`openssh-client`, matching Wefty's minimum Linux `systemd >= 242` floor).

If `ssh-keygen` is missing or too old to support `-Y verify`, `install.sh` fails
closed before downloading or writing any files, with no unsigned fallback and no
implicit source fallback. The documented fail-closed compatibility path is:

1. Install `openssh-client` (>= 8.2) on Linux and rerun `install.sh`; or
2. On a minimal or air-gapped host where OpenSSH >= 8.2 cannot be installed,
   verify `wefty-release-manifest.json`, `wefty-release-manifest.json.sig`, and
   the platform tarball on another trusted machine that has OpenSSH >= 8.2 (or
   an existing `wefty` binary), transfer the verified tarball to the target
   host, and install with `wefty setup`.

## Keyset lifecycle, rotation, and Gate 1 state

`internal/releaseverify.TrustedKeys` holds a structured keyset (`active` or
`retiring`, role `release` or `recovery`, optional `not_before`/`not_after`):

- Routine rotation uses a two-release overlap (add new active key while signing
  with old key, cut over signing to new key while marking old key `retiring`,
  then remove old key in the next release).
- An offline `recovery` key is reserved for emergency revocation of a
  compromised CI signing key without manual reinstalls.
- **Gate 1 state:** `TrustedKeys` in `internal/releaseverify/keys.go` and the
  `allowed_signers` block in `install.sh` are intentionally empty until Gate 2
  key setup. Both fail closed (`no trusted release signing keys are configured`)
  in production mode. Isolated tests and `.github/workflows/release-validate.yml`
  exercise the full flow with ephemeral keys generated in temporary directories
  and `test_only: true` manifests, which production verifiers always reject.

## Advisory update checks (never auto-upgrades)

Update checks never download binary tarballs and never mutate the installation:

- `wefty upgrade --check`: runs a live, uncached signed manifest check (exit 0;
  JSON exposes `update_check`).
- `wefty status`: reads the 24-hour cache (`~/.config/wefty/update-check.json`,
  mode `0600`) or runs a bounded 2-second check when trusted keys exist; text
  output adds a line only when a newer verified stable release is available,
  leaving normal status text and exit codes unchanged otherwise.
- `wefty doctor`: emits an advisory `wefty-update` finding (`warning` when a
  newer verified release exists; informational `ok` when up to date,
  non-release build, disabled, or unverified). It never flips `healthy` to
  `false` or changes exit codes.
- `WEFTY_NO_UPDATE_CHECK=1` disables outbound update checks (`state: "disabled"`).
- Offline, timeout, HTTP error, bad signature, or unconfigured keys always
  report `state: "unverified"` with a concise `reason` — never `"up_to_date"`.
- Non-release builds (`dev` or commit SHA) report `state: "non_release_build"`
  alongside the verified `latest_version`.

## Stage separation (Gate 1 vs Gates 2–4)

- `.github/workflows/release-validate.yml` runs on PRs and `main` with strictly
  `permissions: { contents: read }`, zero secrets, zero environments, and zero
  release publication paths.
- `docs/release/release.yml.template` documents the future `v*` tag-triggered
  draft-release workflow (isolated Linux/macOS signing and publish Environments,
  Apple Developer ID + `notarytool`, `gh release create --draft`). It remains
  inactive outside `.github/workflows/` until separate owner approval in Gate 2.
