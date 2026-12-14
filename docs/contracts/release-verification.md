# Signed release packaging and verification (Stage 1A)

This contract specifies Wefty's secretless release packaging, signed manifest
verification, bounded archive extraction, and PR validation CI (`#1726`,
Stage 1A). User-facing installer, signed `wefty upgrade`, and advisory update
checks are staged separately in Stage 1B; existing `wefty setup`, `wefty
upgrade`, `wefty status`, and `wefty doctor` behavior and documentation remain
unchanged in this stage.

## Scope and supported platforms

Wefty v1 releases ship four Unix platform archives only:

- `darwin/arm64`
- `darwin/amd64`
- `linux/arm64`
- `linux/amd64`

Windows is explicitly excluded. All four Wefty product binaries depend on POSIX
primitives, Unix domain sockets, `flock`, and launchd/systemd service managers;
both packaging (`internal/releasepkg`) and verification (`internal/releaseverify`)
refuse Windows targets fail-closed.

## Release asset matrix and role isolation

Each release tag `<tag>` (`vX.Y.Z` for stable, `vX.Y.Z-(alpha|beta|rc).N` for
prerelease) packages:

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

The four product entry points (`cmd/wefty`, `cmd/wefty-l1`, `cmd/wefty-l3`,
`cmd/wefty-agent`) accept additive `-X main.version=<tag> -X main.commit=<sha>`
linker metadata without altering `--version` output contracts (stdout remains
the exact version string).

Role isolation is enforced by `internal/releaseverify` during extraction and
staging:

- `control-plane` stages all four binaries (`wefty`, `wefty-l1`, `wefty-l3`,
  `wefty-agent`) plus `skills/wefty/SKILL.md`.
- `join` stages only `wefty` and `wefty-agent` plus `skills/wefty/SKILL.md`;
  `wefty-l1` and `wefty-l3` are never extracted into staging.

## Fixed-version URLs vs signed content vs immutable release mechanics

A release tag URL alone (`/releases/download/<tag>/<asset>`) is **not**
cryptographically immutable: anyone with repository write permission could
repoint an unprotected tag or replace assets in an unprotected release. Wefty
separates three distinct guarantees:

1. **Fixed-version addressing:** Downloads never use floating
   `/releases/latest/download/...` paths. Latest discovery queries
   `https://api.github.com/repos/Derek-X-Wang/wefty/releases/latest` (strictly
   `api.github.com`, HTTPS-only, rejecting `draft` and `prerelease`), extracts
   a valid SemVer tag, and constructs fixed-version URLs under
   `https://github.com/Derek-X-Wang/wefty/releases/download/<tag>/...`. Every
   redirect hop is checked against the explicit allowlist (`github.com`,
   `objects.githubusercontent.com`, `release-assets.githubusercontent.com`).
2. **Cryptographically signed content:** Before downloading or extracting any
   archive, `internal/releaseverify` checks the OpenSSH `sshsig` Ed25519
   signature over the exact manifest bytes against configured `TrustedKeys`,
   validates `repo`, `tag`, `version`, `channel`, `commit`, `test_only == false`,
   anti-rollback SemVer precedence, and exact target URL, then verifies the
   tarball's exact byte size and SHA-256, then verifies every extracted binary
   and skill SHA-256, executable header (Mach-O on darwin, ELF on linux), and
   macOS `codesign --verify --strict` + `TeamIdentifier` (when
   `apple_notarized: true`).
3. **Server-side tag and release immutability (Gate 2):** Tag protection
   rulesets on `v*` (forbidding tag deletion and force-push) and immutable
   GitHub Release settings are configured by the owner in Gate 2 before any
   production release is tagged.

## Verify-before-extract, assembler validation, and archive safety

Both `internal/releasepkg` (before signing) and `internal/releaseverify`
(before extraction) share the same path-allowlist and Mach-O/ELF executable
header checks:

- Both `internal/releasepkg` (via bounded streaming file reads before signing)
  and `internal/releaseverify` (before extraction) enforce shared compressed
  (`512 MiB`) and total decompressed stream (`512 MiB`) byte caps underneath
  `tar.NewReader` so limits apply before tar can parse metadata/PAX headers,
  plus single-member gzip enforcement, gzip CRC32/ISIZE trailer verification,
  and rejection of non-zero trailing data after tar EOF or trailing compressed
  bytes.
- The assembler rejects unexpected/mislabeled archive filenames in `ArchivesDir`,
  non-regular or oversized compressed files, duplicate tar entries, non-regular
  entries (symlinks, hardlinks, devices, FIFOs), path traversals, mislabeled
  cross-platform binaries, missing required files, and `apple_notarized: true`
  without `apple_team_id` **before** signing or writing outputs.
- Manifest schema, identity, `test_only`, anti-downgrade, skill, and non-empty
  supported-target checks (`ValidateManifestMetadata` /
  `ValidateAllManifestTargets`) run independently of target selection and reject
  empty target maps.
- `internal/releaseverify` enforces hard download byte caps (independent of
  `Content-Length`), per-hop HTTPS redirect host validation, exact archive size
  and SHA-256 verification before decompression, hard total decompressed stream
  caps (`512 MiB` total, `256 MiB` per file), and confined extraction via
  `os.OpenRoot` that rejects symlinks, hardlinks, device nodes, FIFOs, `..`
  traversals, absolute paths, backslashes, duplicate entries, and any path
  outside the fixed allowlist.
- Production clients reject `test_only: true` manifests unconditionally.

## Keyset lifecycle and decoupled rollout flags

`internal/releaseverify.TrustedKeys` holds a structured keyset (`active` or
`retiring`, role `release` or `recovery`, optional `not_before`/`not_after`):

- Routine rotation uses a two-release overlap (add new active key while signing
  with old key, cut over signing to new key while marking old key `retiring`,
  then remove old key in the next release).
- An offline `recovery` key is reserved for emergency revocation of a
  compromised CI signing key without manual reinstalls.
- In Stage 1A (and until Gate 2 key setup), `TrustedKeys` is intentionally
  empty and `DefaultToSignedReleases` is `false`. `SignedReleasesActive()`
  returns `true` only when both `DefaultToSignedReleases` is `true` and
  `len(TrustedKeys) > 0`, keeping key embedding (Gate 2) decoupled from default
  rollout activation (Gate 3/4).

## Stage 1A CI and incomplete release template

- `.github/workflows/release-validate.yml` runs on PRs and `main` with strictly
  `permissions: { contents: read }`, `persist-credentials: false`,
  `go-version-file: go.mod`, 40-hex SHA-pinned actions, zero secrets, zero
  environments, and zero release publication paths.
- It builds actual Wefty binaries for all four Unix targets (`linux/amd64`,
  `linux/arm64`, `darwin/arm64`, `darwin/amd64`), verifies native staging, role
  isolation (`control-plane` vs `join`), and live `--version` execution per
  runner, assembles a 4-target ephemeral test-signed manifest, and verifies
  signature, `SHA256SUMS`, OpenSSH `ssh-keygen -Y verify` interoperability,
  all four targets/roles over isolated loopback HTTP, and negative controls
  (tampered manifest, tampered archive, untrusted key, wrong tag identity, and
  unsupported Windows target).
- `docs/release/release.yml.template` documents the future `v*` tag-triggered
  draft-release workflow (isolated `release-macos-signing` and `release-publish`
  Environments, Apple Developer ID + `notarytool`, `gh release create --draft`).
  It lives outside `.github/workflows/` and begins with an explicit fail-closed
  `INCOMPLETE_TEMPLATE_DO_NOT_ACTIVATE` step so it cannot execute or publish
  even if copied prematurely.

## Stage 1B reuse record and deferred scope (not shipped in Stage 1A)

To keep PR review bounded while preserving prior implementation work in git
history without force-pushing, Stage 1B (user-facing installer, CLI signed
upgrades, advisory update checks, and transactional upgrade state) is deferred
to a follow-up PR.

### Exact branch commits and paths preserved for Stage 1B reuse

Both commits remain reachable on branch `brain/wefty-1726-implement` before the
Stage 1A scoping commit:

- `fdd39b29545d886274209d6e9143adcd901aeb05` — initial Gate 1 CLI, installer,
  advisory update check, and doc integration.
- `3a6c182c98600cb094a31baf91e5f674330884a9` — Round 1 hardening (decoupled
  `DefaultToSignedReleases`, fleet verify-before-conversion-retire ordering,
  refused-rollback `anti_downgrade_floor` preservation, `ahead_of_latest`
  advisory state, per-hop redirect validation, and assembler hardening).

Specific deferred paths to draw from and refine in Stage 1B:

- Signed CLI upgrade & transactional replacement/rollback:
  `cmd/wefty/upgrade_release.go`, `cmd/wefty/upgrade_release_test.go`,
  `cmd/wefty/upgrade_command.go`, `cmd/wefty/upgrade_fleet.go`,
  `cmd/wefty/setup_remove.go`, `cmd/wefty/setup_command.go`,
  `cmd/wefty/json_flags.go`
- Advisory update checks (never auto-upgrades, offline/error -> `unverified`,
  `ahead_of_latest`, `WEFTY_NO_UPDATE_CHECK=1`, zero outbound contact while
  inactive):
  `cmd/wefty/update_check.go`, `cmd/wefty/update_check_test.go`,
  `cmd/wefty/status_command.go`, `cmd/wefty/status_versions.go`,
  `cmd/wefty/fleet_doctor.go`, `cmd/wefty/plain_node_doctor.go`,
  `cmd/wefty/client.go`
- User-facing CLI contracts and docs:
  `docs/contracts/plain-node-upgrade.md`, `docs/contracts/fleet-upgrade.md`,
  `docs/contracts/fleet-doctor.md`, `README.md`, `SECURITY.md`
- Bootstrap installer reference (to be replaced by a thin pinned verifier rather
  than duplicating Go verification in POSIX shell):
  `install.sh`, `scripts/test-install-release.sh`

### First-download trust options to decide and prove in Stage 1B

Zero-Go target machines installing Wefty for the first time must never execute
an unauthenticated downloaded binary. Stage 1B will implement and prove:

1. **Recommended primary path — thin version-pinned POSIX bootstrap + single Go
   verifier:** A small `install.sh` pinned to `<tag>` and embedded
   `allowed_signers` verifies the detached `sshsig` manifest with OpenSSH
   `ssh-keygen -Y verify` (>= 8.2), verifies the exact archive SHA-256 and
   bounded extraction of ONLY `bin/wefty` (or a signed standalone `wefty`
   binary), checks its exact SHA-256 from the signed manifest, and ONLY THEN
   executes that verified `wefty` binary to perform full archive verification,
   role-selective staging, SemVer anti-downgrade, and atomic/transactional
   installation/rollback. This avoids duplicating manifest parsing, redirect
   enforcement, role extraction, and rollback state machines in shell while
   requiring zero Go toolchain on target hosts.
2. **Fail-closed compatibility path for hosts without OpenSSH >= 8.2:** Refuse
   unsigned downloads and refuse implicit source fallback. Operators either
   install `openssh-client` (>= 8.2) or verify the signed manifest + tarball
   offline on another trusted machine (with OpenSSH >= 8.2 or an existing
   `wefty` binary) and transfer the verified archive for local installation.
