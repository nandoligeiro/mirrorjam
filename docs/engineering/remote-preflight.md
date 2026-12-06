# Remote preflight

Use the existing Increment CI workflow on development branch pushes before opening a functional pull request. This is the same pinned-toolchain quality job, not a reduced substitute. Branch prefixes: feat/, fix/, chore/, docs/. No write token, automatic formatting commits, or bypasses.

## Procedure

1. Implement on a dedicated branch. If local Rust is available, format and run scripts/preflight.sh before pushing.
2. If local tooling is unavailable, inspect Increment CI for the exact pushed head SHA. Fix formatting, locked dependency resolution, Clippy or unit-test failures on that branch. Recheck the new SHA. Cancelled, absent, skipped or pending runs do not count.
3. Only after a successful branch run, open a draft PR. Require every PR workflow, including integration and distribution tests, before marking ready. Maintainer merges; check main again.
4. The trigger bootstrap PR is an explicit one-time exception to the pre-PR rule if no branch run is available. Verify the new trigger on its own branch and subsequent feature branches.

## Boundaries

This does not eliminate defects or replace integration tests, nor enforce GitHub branch protection. A branch push can start another quality run; existing concurrency cancels superseded runs on the same ref. Opening a PR may also run the quality gate again. No background monitoring is assumed. Never expose secrets in diagnostics.

The H1c.3b functional scope (endpoint trust/egress, mounted secret rotation evidence) remains pending and must not be enabled solely by this engineering change.
