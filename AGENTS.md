# MirrorJam engineering guidelines

- Follow maintainer PRD v0.2 and accepted specs/ADRs; proposed decisions are not accepted decisions. Do not bypass Assess go/no-go for broad implementation.
- English code and documentation; no proprietary data, real credentials or organization-specific references.
- Core independent of Kafka/Axum/cloud SDKs; pragmatic ports and adapters; safe idiomatic Rust, typed errors, bounded resources, structured cancellation. No unsafe or unjustified runtime unwrap/expect.
- Disable auto commit/store. Only successful target delivery reports advance contiguous delivered-sequence progress; account for legitimate offset gaps. Serialize monotonic commits and fence stale assignments. Never silently reset expired offsets or discard records.
- Preserve binary keys, payloads, ordered duplicate headers, tombstones and partition mapping. One in-flight per partition initially. At-least-once permits duplicates; no strict ordering claim across failures/rebalances.
- Bound native and application buffers; maintain poll/heartbeats under backpressure. Keep flows isolated. Never log secrets or payloads.
- Use specify → plan → tasks → implement → verify; small PRs, acceptance criteria, deterministic tests and ADRs. Require fmt, clippy -D warnings and tests once workspace exists.
- No cloud certification, performance or production readiness claims without evidence. One cloud-neutral multiarch image and separate Helm chart; release publication requires maintainer approval.
