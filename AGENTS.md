# wefty — agent configuration

## Agent skills

### Issue tracker

Issues live in GitHub Issues (`Derek-X-Wang/wefty`), driven via the `gh` CLI. See `docs/agents/issue-tracker.md`.

### Triage labels

Default five-role vocabulary (`needs-triage`, `needs-info`, `ready-for-agent`, `ready-for-human`, `wontfix`). See `docs/agents/triage-labels.md`.

### Domain docs

Single-context: `CONTEXT.md` + `docs/adr/` at repo root (created lazily by /domain-modeling). See `docs/agents/domain.md`.

## Development gates

Use the existing public GitHub PR CI (draft PRs are fine) for the routine
test and build gates in `.claude/skills/wefty-dev/SKILL.md` ("Gates").
For routine verification, read source and inspect diffs locally; run tests
and builds on hosted runners. Before merging or claiming the
gates pass, verify `all-tests-pass` and every other required check for the
exact PR head, and preserve independent review. Report skipped or unrun
checks as NOT-RUN. Real-machine, credentialed and production checks remain
subject to their existing approval gates.
