# Foundation slice — specify / plan / tasks / verify
Approved gate: PR #9 merged; main commit 528bf26e1ddcc7cac45146a23a473e995a5838ca all six workflows passed.

## Specify
Create root Rust workspace with core and CLI only; isolated assessment spikes remain standalone. CLI help/version explicitly experimental; unimplemented commands fail nonzero without echoing input. Core validates partition and record offset values, including overflow boundary. Offset arithmetic never authorizes a commit.

## Plan
Use spike-proven Rust 1.85.1, edition 2024, resolver 3. No third-party dependencies in this slice; use std argument parsing until CLI requirements justify a parser. All crates forbid unsafe Rust. Workspace lockfile contains only local packages; constructed from manifests, not generated locally (Cargo unavailable in authoring runtime). CI must validate it with --locked before acceptance. Future external dependencies require actual Cargo-generated lockfile updates.

## Tasks / verify
- [x] Add workspace and toolchain, isolate spikes.
- [x] Add typed domain values with boundary tests.
- [x] Add CLI help/version and unsupported argument tests.
- [ ] Confirm fmt, clippy, locked tests and existing spike regressions in CI.
- [ ] Confirm maintainer merge and green main.
Not included: YAML, engine, Kafka adapter, real replication, management, OCI, Helm or release. No production readiness claim.
