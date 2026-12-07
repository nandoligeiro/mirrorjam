# MirrorJam engineering guidelines

- Follow maintainer PRD v0.2 and accepted specs/ADRs; proposed decisions are not accepted decisions. Do not bypass Assess go/no-go for broad implementation.
- English code and documentation; no proprietary data, real credentials or organization-specific references.
- Core independent of Kafka/Axum/cloud SDKs; pragmatic ports and adapters; safe idiomatic Rust, typed errors, bounded resources, structured cancellation. No unsafe or unjustified runtime unwrap/expect.
- Disable auto commit/store. Only successful target delivery reports advance contiguous delivered-sequence progress; account for legitimate offset gaps. Serialize monotonic commits and fence stale assignments. Never silently reset expired offsets or discard records.
- Preserve binary keys, payloads, ordered duplicate headers, tombstones and partition mapping. One in-flight per partition initially. At-least-once permits duplicates; no strict ordering claim across failures/rebalances.
- Bound native and application buffers; maintain poll/heartbeats under backpressure. Keep flows isolated. Never log secrets or payloads.
- Use specify → plan → tasks → implement → verify; cohesive PRs of up to four related increments (isolate high-risk changes when needed), atomic commits, per-increment acceptance criteria, deterministic tests and ADRs. Require fmt, clippy -D warnings and tests once workspace exists.
- No cloud certification, performance or production readiness claims without evidence. One cloud-neutral multiarch image and separate Helm chart; release publication requires maintainer approval.

## Pre-PR verification

- Before opening a ready-for-review PR, run `cargo fmt --all`, then `bash scripts/preflight.sh` with the pinned toolchain and native dependencies installed. Commit all formatting and the Cargo-generated lockfile; never fabricate dependency checksums.
- If local tooling is unavailable, push a `feat/`, `fix/`, `chore/` or `docs/` branch and inspect the Increment CI push run for the exact candidate head SHA before opening the functional PR. Correct any failures on that branch and verify the new SHA; never reuse an older green run. Open the PR as draft only after the branch gate passes, then require all PR checks before marking ready. The bootstrap PR enabling this trigger is the sole transition exception. Develop the next isolated feature branch during post-merge verification when useful, but require a green main baseline before opening the next PR. Record limitations, never ask maintainers to repeatedly triage expected failures, and never weaken locked builds or lint gates.
