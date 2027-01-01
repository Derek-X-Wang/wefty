# Signed release packaging and offline verification (Stage 1A)

This contract specifies Wefty's secretless four-platform release packaging,
signing, offline package verification, and PR validation CI (`#1726`,
Stage 1A — offline-only cut). HTTP download/staging, role extraction,
loopback harness, latest/advisory/downgrade checks, and device
installation/upgrade are deferred to Stage 1B; existing `wefty setup`, `wefty
upgrade`, `wefty status`, `wefty doctor`, trust defaults, and runtime binaries
have zero dependency on release packages and remain unchanged.

## Scope and supported platforms

Wefty v1 releases package four Unix platform archives only:

- `darwin/arm64` (built and natively `--version`-checked on `macos-15`)
- `darwin/amd64` (Intel macOS: cross-built on `macos-15` and offline-verified — Mach-O `x86_64` header, digests, archive integrity, and signed manifest — not natively executed on CI runners)
- `linux/arm64` (built and natively `--version`-checked on `ubuntu-24.04-arm`)
- `linux/amd64` (built and natively `--version`-checked on `ubuntu-24.04`)

Windows is explicitly excluded. All four Wefty product binaries depend on POSIX
primitives, Unix domain sockets, `flock`, and launchd/systemd service managers;
both packaging (`internal/releasepkg`) and offline verification
(`internal/releaseverify`) refuse Windows targets fail-closed
(`ErrUnsupportedPlatform`).

## Release asset matrix and offline role checks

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
the exact version string) and without importing `internal/releaseverify` or
`internal/releasepkg`.

Offline package verification validates both role content requirements inside
every archive without extracting or installing files:

- `control-plane`: `bin/wefty`, `bin/wefty-l1`, `bin/wefty-l3`,
  `bin/wefty-agent`, and `skills/wefty/SKILL.md`
- `join`: `bin/wefty`, `bin/wefty-agent`, and `skills/wefty/SKILL.md`

## Single shared bounded streaming walker and atomic staged outputs

Assembly (`internal/releasepkg.AssembleRelease`) and offline verification
(`internal/releaseverify.VerifyOfflineReleaseDir`) share one streaming archive
walker (`internal/releaseverify.InspectArchiveFile` / `OpenBoundedTarGz`):

- **Zero whole-archive or whole-binary memory buffering & producer write caps:**
  - `PackageTargetArchive` streams bounded input files (`OpenBoundedRegularFile`)
    directly into a temporary `.tar.gz` file inside `OutputDir`, enforces
    producer byte budgets **while writing** on both sides of gzip via
    `StrictLimitWriter` (covering the entire tar stream — headers, payloads,
    padding, and `tar.Writer.Close()` EOF blocks — and the entire compressed
    stream — gzip header, deflate output, and `gzip.Writer.Close()` CRC32/ISIZE
    trailer), syncs/closes, and atomically renames into place only on complete
    success.
  - `InspectArchiveFile` opens local archives via `OpenBoundedRegularFile`
    (verifying regular file and compressed byte cap `<= 512 MiB`, or
    `<= min(512 MiB, signed target.Size)` during offline verification, before
    any allocation and throughout streaming), streams through
    `OpenBoundedTarGz` (enforcing `512 MiB` decompressed cap underneath
    `tar.NewReader` before tar parses metadata/PAX headers, `256 MiB` per
    member, `<= 64` entries), validates Mach-O/ELF headers from a bounded 4 KiB
    prefix, and enforces `VerifyEndOfStream()` (single-member gzip via
    `Multistream(false)`, post-tar zero-only drain within the same `512 MiB`
    decompressed cap forcing CRC32/ISIZE validation, and rejection of trailing
    compressed bytes or concatenated gzip streams).
- **Sign only validated inputs & single atomic directory rename:**
  - `AssembleRelease` requires a fresh (non-existent) `OutputDir` and refuses
    any already-existing destination with `ErrOutputExists` and zero writes.
  - It constructs its candidate set from opened bounded files; once a target is
    selected, any missing/vanished/read error aborts assembly rather than
    skipping it. Every archive is validated through `InspectOpenArchiveFile`,
    rejecting unexpected/mislabeled archive filenames, duplicates, symlinks,
    hardlinks, path traversals, mislabeled binaries, missing entries, malformed
    `key_id` principals, and invalid manifest invariants **before** signing.
  - **Single promoted-directory invariant:** the atomically published directory
    contains **exact** manifest archives plus `wefty-release-manifest.json`,
    `wefty-release-manifest.json.sig`, and `SHA256SUMS` — and nothing else (any
    test `allowed_signers` helper lives in test/CI scratch outside the release
    directory). All files are fsynced and verified offline (`VerifyOfflineReleaseDir`
    with `VerifySHA256Sums` + `RequireExactInventory`) inside a hidden sibling
    staging directory on the same filesystem, then published via **one** atomic
    `os.Rename(stageDir, outDir)`. Any failing or losing concurrent assembly
    cleans up its staging directory and never leaves mixed or partial outputs.
- **Target-independent manifest validation:**
  - `ValidateManifestMetadata` and `ValidateAllManifestTargets` validate
    schema, identity, `test_only`, skill digests, and supported-platform target
    keys independently of target selection and reject empty target sets
    (`ErrManifestInvalid`).

## Fixed-version URLs vs signed content vs immutable release mechanics

A release tag URL alone (`/releases/download/<tag>/<asset>`) is **not**
cryptographically immutable: anyone with repository write permission could
repoint an unprotected tag or replace assets in an unprotected release. Wefty
separates three distinct guarantees:

1. **Fixed-version addressing:** Manifests record fixed-version asset URLs
   under `https://github.com/Derek-X-Wang/wefty/releases/download/<tag>/...`
   (never floating `/releases/latest/download/...`).
2. **Cryptographically signed content:** OpenSSH `sshsig` Ed25519 signatures
   over exact manifest bytes bind `repo`, `tag`, `version`, `commit`, `channel`,
   `key_id`, `test_only`, archive SHA-256/size, and inner binary/skill digests.
3. **Server-side tag and release immutability (Gate 2):** Tag protection
   rulesets on `v*` and immutable GitHub Release settings are configured by the
   owner in Gate 2 before any production release is tagged.

## Keyset lifecycle, guarded download/staging, and Stage 1B integration boundaries

- `internal/releaseverify.TrustedKeys` is intentionally empty and
  `internal/releaseverify.DefaultToSignedReleases` is `false`
  (`SignedReleasesActive() == false`) so no production trust or default network
  activity is enabled before Gate 2 key setup and separate operational rollout
  approval.
- **Guarded fixed-version download & confined role staging (`internal/releaseverify.Client`):**
  - Treats fixed tag URLs (`/releases/download/<tag>/<asset>`) strictly as
    version addressing, never as proof of immutability.
  - Constructs and retains its own validated production `*http.Transport`
    (`TLSClientConfig.MinVersion = tls.VersionTLS12`,
    `InsecureSkipVerify = false`, `Jar = nil`), with no exported transport or
    `http.Client` injection surface (isolated loopback overrides are
    package-private to tests). Enforces strict API (`api.github.com`) and asset
    (`github.com`, `objects.githubusercontent.com`,
    `release-assets.githubusercontent.com`) host allowlists, per-hop redirect
    validation (max 5 hops) that strips `Authorization`/`Cookie`/`Proxy-Authorization`
    headers, and bounded responses independent of `Content-Length`.
  - Verifies the Ed25519 `sshsig` manifest signature FIRST, validates the
    **entire** manifest (metadata and every declared target asset, identical to
    offline `ValidateAllManifestTargets`) before selecting the host target,
    rejects out-of-range SemVer numeric components (`> math.MaxInt32`) with
    `ErrVersionOutOfRange` before any policy/advisory check, and enforces
    SemVer anti-downgrade (`CurrentVersion` and fail-closed
    `AntiDowngradeFloor`, overridable only via explicit `AllowDowngrade`).
  - Downloads the tarball with a hard byte cap (`min(512 MiB, target.Size)`),
    verifies exact tarball size and SHA-256 **before** decompression/extraction,
    then streams through the single shared `walkBoundedTarGz` +
    `VerifyArchiveAgainstTarget` + `VerifyEndOfStream` walker into confined
    `os.OpenRoot` staging extracting **only** the requested role
    (`control-plane`/`legacy-plain`: all 4 binaries + skill; `join`: `wefty`,
    `wefty-agent` + skill — never `wefty-l1`/`wefty-l3`), validates streaming
    4 KiB Mach-O/ELF headers and macOS `codesign --verify --strict` +
    `TeamIdentifier` (when `apple_notarized: true`), requires the caller's
    parent directory to already exist (never creating missing parent
    directories), and publishes `StageDir` via kernel-atomic no-replace
    promotion (`RenamexNp(..., RENAME_EXCL)` on darwin / `Renameat2(..., RENAME_NOREPLACE)`
    on linux — refusing already-existing destinations, including empty
    directories, with `ErrStageExists` and zero writes).
  - Never executes downloaded binaries and never falls back to unsigned
    downloads or source builds on verification failure.
- **Read-only advisory update checks (`Client.CheckForUpdate`):**
  - Fetches and validates the full signed manifest (all targets + signature +
    bounded SemVer) using metadata only (zero tarball downloads, zero local
    writes, never auto-upgrades).
  - Classifies `disabled`, `unverified` (offline, timeout, HTTP error, bad
    signature, invalid sibling target, out-of-range version, or empty keys —
    never `up_to_date`), `non_release_build`, `ahead_of_latest`, `up_to_date`,
    and `update_available`.
- **Read-only signed upgrade check & preparation (`wefty upgrade --check-release [--version TAG]` — Stage 1B-2):**
  - Provides an explicit read-only verification and local preflight entry point
    built on `internal/releaseverify.DefaultClient()` without exposing a signed
    apply flag or modifying existing bare (`wefty upgrade`) / pinned
    (`wefty upgrade --commit SHA`) source upgrades.
  - Canonically resolves `os.TempDir()` and installed home/data/config/bin/
    launchAgents boundaries (following symlinks/aliases) and refuses unsafe
    containment before creating ephemeral scratch (`wefty-.upgrade-check-*`).
    Removes ephemeral scratch on both success and failure, failing truthfully
    (`cleanup_failed` / joined error) if cleanup fails rather than reporting a
    passed check. Never creates installation locks, never deletes old
    `.upgrade-*` scratch, never opens live SQLite databases or sidecars, and
    never touches services, claims, settings, `setup-files.json`,
    `upgrade-drain.json`, `upgrade-rolling.json`, or `plain-conversion.json`.
  - Reads `setup-files.json` fail-closed (regular file, `<= 1 MiB`, strict JSON
    rejecting exact and case-folded duplicate keys and unknown fields,
    `version == 1`, preserving valid legacy v1 receipts with omitted optional
    fields), verifies signature/archive/role staging via `#1746`'s shared
    verifier, verifies binary digests and `--version`, runs read-only
    `--profile-preflight` (verified in `internal/serviceplan/preflight.go` to
    read only `paths.profile` without opening SQLite or network listeners),
    validates `skills/wefty/SKILL.md` confined via `os.OpenRoot`, and explicitly
    marks SQLite state compatibility as `state_preflight_deferred: true`
    (deferred to the separate apply stage because even `mode=ro` SQLite WAL
    opens can create or mutate `-shm` sidecar files).
  - Reports clear pass/refusal in both text and `--json` formats and explicitly
    distinguishes verification from configured production trust
    (`trust_configured: false`, `trust_source: "unconfigured_production"` until
    Gate 2 real trust anchors + rollout activation; temporary test keys are
    available only through an internal `injected_test_seam`).
- **Follow-up Stage 1B-3 signed apply invariants (captured for separate PR; NOT coded here):**
  - Prior additive commits on `brain/wefty-1726-upgrade-wiring` (`9edd50ef`,
    `7d56032c`, `363d9ce8`) remain preserved in branch history as design input
    for the separate signed apply PR. That follow-up must satisfy all of:
    1. **Anti-downgrade floor durability across every terminal path:** the
       verified candidate floor must survive failed/refused rollback (plain
       nonrolling and fleet), terminal rolling interruption / destructive
       rollback refusal, and plain-to-fleet conversion without premature
       mutation of the live install receipt (`setup-files.json`).
    2. **One strict recovery decoder:** a single strict JSON decoder rejecting
       exact/case-folded duplicate keys, unknown/conflicting fields, and signed
       recovery records missing `candidate_floor`, while retaining valid legacy
       v1 receipts and legacy non-signed drain/rolling recovery records.
    3. **Atomic ownership and commit:** complete all verification, preflight,
       and skills validation before any existing-state mutation; durably persist
       recovery floor ownership before live writes; fail closed on unresolved
       signed recovery records; and preserve signed vs source `upgrade_source`
       identity across every recovery path.
  - Fresh-install bootstrap (`install.sh` independently authenticating `wefty`
    via `ssh-keygen -Y verify` + exact SHA-256 before execution), advisory
    update checks on `status`/`doctor`, Gate 2 trust anchor provisioning, and
    operational rollout activation remain separate stages.
- `.github/workflows/release-validate.yml` runs on PRs and `main` with strictly
  `permissions: { contents: read }`, `persist-credentials: false`,
  `go-version-file: go.mod`, 40-hex SHA-pinned actions, zero secrets, zero
  environments, and zero release publication paths.
- For every target (`linux/amd64`, `linux/arm64`, `darwin/arm64`,
  `darwin/amd64`), PR CI runs **two independent real builds** with separate
  `GOCACHE` directories and asserts byte-identical SHA-256 archive hashes.
  `linux/amd64`, `linux/arm64`, and `darwin/arm64` execute `--version` checks
  on freshly built native binaries; `darwin/amd64` (Intel macOS) is cross-built
  on `macos-15` and offline-verified without native execution.
- `release-matrix-assemble-verify` assembles the four real archives with an
  ephemeral test key, runs `release-tool verify --require-full-matrix
  --verify-negative-controls` completely offline, and independently checks
  `sha256sum -c SHA256SUMS` and `ssh-keygen -Y verify`.
- `docs/release/release.yml.template` lives outside `.github/workflows/` and
  begins with an explicit fail-closed `INCOMPLETE_TEMPLATE_DO_NOT_ACTIVATE`
  step so it cannot run or publish even if copied prematurely.

## Stage 1B (device/download follow-up) reuse record

Prior branch revisions remain intact in additive history on
`brain/wefty-1726-implement` for reuse in the separate device/download follow-up:

- `fdd39b29545d886274209d6e9143adcd901aeb05` — initial CLI upgrade, advisory
  update check, installer, and user-facing contract integration.
- `3a6c182c98600cb094a31baf91e5f674330884a9` — Round 1 hardening (decoupled
  `DefaultToSignedReleases`, fleet verify-before-conversion-retire ordering,
  refused-rollback `anti_downgrade_floor` preservation, `ahead_of_latest`
  advisory state, per-hop HTTPS redirect host allowlist).
- `54b64517cadc5b35fd3020215293d5c7038e6732` — `internal/releaseverify/download.go`
  (HTTPS download client, redirect allowlist, latest release API discovery,
  `CurrentVersion`/`AllowDowngrade` checks, `os.OpenRoot` role-selective
  extraction, macOS `codesign --verify` + `TeamIdentifier` check),
  `DefaultToSignedReleases`/`SignedReleasesActive` in
  `internal/releaseverify/keys.go`, and loopback HTTP verification harness in
  `scripts/release-tool/main.go`.

Deferred paths to draw from and refine in the device/download follow-up:

- HTTP download, staging, role extraction, macOS `codesign`, and rollout flags
  (`54b64517`): `internal/releaseverify/download.go`,
  `internal/releaseverify/keys.go`, `internal/releaseverify/manifest.go`,
  `internal/releaseverify/verify_test.go`
- Signed CLI upgrade & transactional replacement/rollback (`3a6c182c`):
  `cmd/wefty/upgrade_release.go`, `cmd/wefty/upgrade_release_test.go`,
  `cmd/wefty/upgrade_command.go`, `cmd/wefty/upgrade_fleet.go`,
  `cmd/wefty/setup_remove.go`, `cmd/wefty/setup_command.go`,
  `cmd/wefty/json_flags.go`
- Advisory update checks (`3a6c182c`):
  `cmd/wefty/update_check.go`, `cmd/wefty/update_check_test.go`,
  `cmd/wefty/status_command.go`, `cmd/wefty/status_versions.go`,
  `cmd/wefty/fleet_doctor.go`, `cmd/wefty/plain_node_doctor.go`,
  `cmd/wefty/client.go`
- User-facing CLI contracts and docs (`3a6c182c`):
  `docs/contracts/plain-node-upgrade.md`, `docs/contracts/fleet-upgrade.md`,
  `docs/contracts/fleet-doctor.md`, `README.md`, `SECURITY.md`
- First-download bootstrap (`3a6c182c` reference, to be replaced in Stage 1B by
  a thin version-pinned POSIX verifier that checks `ssh-keygen -Y verify` +
  exact SHA-256 of `wefty` before delegating to the single Go verifier, plus
  offline verification compatibility for hosts without OpenSSH >= 8.2):
  `install.sh`, `scripts/test-install-release.sh`
