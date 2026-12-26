---
name: wefty-dev
description: Development conventions for working on the wefty codebase itself — gates to run, decision authorities to respect, lane structure, and commit rules. Use at the start of any session that edits wefty source.
---

# Developing wefty

## Decision authorities (read before designing)

1. `CONTEXT.md` — the ratified vocabulary. Use its terms exactly; each entry
   lists words to avoid. New concept → domain-modeling session, not ad-hoc
   naming.
2. `docs/adr/` — standing decisions. ADR-0001 (the brain stays home) governs
   the OSS/cloud boundary: nothing cloud-specific lands in this repo.
3. `docs/2026-08-06-wefty-v1-design.md` — the locked v1 architecture and
   build order (M3 oci → M4 Fly → M5 Daytona, swapped 2026-10-03). Do not relitigate silently;
   contradicting it needs an explicit new decision.
4. `docs/contracts/` — state machines, lease/fencing/dispatch-key rules, the
   run execution context. Implementation must match; changing a contract
   means changing the doc in the same commit.

## Gates — hosted PR CI before claiming anything works

Read the source and inspect the diff locally. Use the existing public GitHub
PR CI, including draft PRs targeting `main`, for routine tests and builds.
Do not run those gates on Derek's Macs. The full scope remains formatting
(`gofmt`), Fabric import boundary, `go vet ./...`, `go test ./...`, and the
dogfood dependency install, lint, typecheck, test and build (the CI `npm test`
script includes the build).

Before merging or claiming the gates pass, verify a successful
`all-tests-pass` and every other required check against the exact current PR
head, together with independent review. Recheck after any head change. Check
other applicable CI evidence lanes as well; report skipped, absent or unrun
checks as NOT-RUN, distinct from passed, failed, pending or cancelled checks.
Resolve required failures and missing required checks before merge.

Use the failed CI job's logs, exit status and test reports to diagnose failures.
For Go timeouts, inspect the unfinished tests and per-test times from the
hosted macOS lane; use the configured CI timeouts and retest fixes through PR
CI. Never pipe test output through `tail`/`grep` in a way that masks the exit
code — a `| tail -1` once put a red suite on public main.

### Sandboxed checks and host checks

The l1 TestMain supplies a fixed test boot identity in a sandbox that blocks
the host boot-identity read (`kern.bootsessionuuid` on macOS) and keeps real
elapsed time. Explicitly injected clocks keep their own identity. The
strict-path test `TestStoreSystemClockBootIdentity` reads the real host
identity and verifies that OpenStore refuses an unavailable identity before
it skips the host success path for a permission denial. The injected-failure
test `TestAttemptLeaseBootIdentityFailureRefusesOpen` always runs.

The full Go test gate needs a runner with access to the real host boot
identity. `./cmd/wefty` tests launch production `wefty-l1` binaries, which
require that identity. `./agent` also launches production `wefty-l1` and
`wefty-agent` binaries; its in-process L1 stores and managed-root process
inventory can read the host identity too. An l1 test clock does not change
those binaries or other packages' tests. If a runner denies that read,
report affected host checks as NOT-RUN and investigate the CI failure or
missing evidence. Never send a sandbox-denied command through `wefty exec`.
Product binaries have no boot-check bypass flag or environment variable.
A passing l1 subset does not replace the full gates above. Any additional
real-machine, credentialed or production validation still requires its
existing approvals.

## Hard rules

- **Fabric seam**: no `tailscale.com/...` import outside `fabric/tsnet`; no
  Tailscale types, MagicDNS names, or `svc:` names on any public surface.
  Litmus: could actnel implement the interface without knowing Tailscale
  existed?
- **Sandcastle** stays exactly `@ai-hero/sandcastle@0.12.0`, only inside
  `workflows/dogfood/`. Its structured output requires `maxIterations: 1` —
  multi-iteration steps use the two-phase pattern (work run + same-session
  resume for extraction).
- **Timing tests**: injected clocks for state logic; integration tests using
  real processes need ≥1s leases (200ms flakes on shared CI runners).
- **Commits**: DCO sign-off (`git commit -s`); commit bodies carry the why
  (see repo git log for the house style).

## CI shape

`contract-gate.yml` (PR + main): acceptance-image, unit, debian-systemd-252,
sqlite-integration, Linux runner and three parallel Linux service-acceptance
legs, macos-contract, dogfood-workflow and branch-gates-workflow — all secretless
by construction. The single macos-contract job runs the ordinary Go suite, the
tagged cmd/wefty suite and the remaining tagged packages serially with isolated
segment state. Its three results and job result are required by `all-tests-pass`,
the fail-closed required aggregate check. `tsnet-smoke.yml`
(main + weekly, never PRs) holds the only secret; armed via repo variable
`TSNET_SMOKE_REQUIRED=true`. `tsnet-headscale.yml` (PR + main, secretless)
runs the four `tsnet_smoke` tests and a tagged-key negative control against a
Headscale and DERP relay that `scripts/tsnet-headscale-lane.sh` starts on the
runner; it is not yet an `all-tests-pass` input. `action-pins.yml` (PR +
weekly, secretless) runs `scripts/action-pins` to resolve each remote `uses:`
ref through the GitHub API (PR: introduced or changed refs only); exit 3 means
the API was unavailable, not an invalid pin; rerun the CI job. It is not an
`all-tests-pass` input. `release-validate.yml` (PR + main) independently runs
release contract tests, reproducible platform builds and offline verification.
`service-acceptance-realtiming.yml` and `computer-seats.yml` provide independent
PR evidence for matching paths on `batch/*` heads or PRs labeled `full-ci`;
report these checks as NOT-RUN when their triggers or job conditions skip them.

## Dogfood

Prefer submitting implementation tasks to the cluster itself (see the public
`skills/wefty` skill) — the acceptance lanes in
`docs/acceptance/v0.1-dogfood.md` are the reference for running the stack.
