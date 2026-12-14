# Security

Report suspected vulnerabilities privately through GitHub private vulnerability reporting in this repository's Security tab.
There is no bug bounty.
Responses are best effort.

## Release Signing & Trust Bootstrap

Wefty verifies GitHub Release manifests (`wefty-release-manifest.json` + `wefty-release-manifest.json.sig`) using OpenSSH `sshsig` Ed25519 signatures (namespace `wefty-release-manifest-v1`, SHA-512) against compiled-in trusted public keys (`internal/releaseverify/keys.go`) and the pinned `allowed_signers` block in `install.sh`.

- **Warm upgrades (`wefty upgrade`):** Verified strictly against the compiled-in `TrustedKeys` keyset with zero Trust-On-First-Use (TOFU) network key fetching.
- **Cold start (`install.sh`):** First-time download of `install.sh` on a clean machine relies on GitHub HTTPS plus out-of-band comparison of the pinned signing public key fingerprints below (and, once Apple Developer ID notarization is enabled in Gate 2, independent macOS Gatekeeper verification).
- **Current Gate 1 status:** Production release signing keys and offline recovery keys are not yet generated or embedded (deferred to Gate 2). Production release verification fails closed until real public keys are published here, in `internal/releaseverify/keys.go`, and in tagged release notes.

See [docs/contracts/release-verification.md](docs/contracts/release-verification.md) for the full verification, key-rotation, and fail-closed compatibility contract.
