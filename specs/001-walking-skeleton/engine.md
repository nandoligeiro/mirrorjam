# Engine and ports slice

## Specify
One sequential, experimental replication session bound to a source partition and mapped destination. Preserve opaque binary keys/payloads including null versus empty, ordered duplicate headers, optional timestamp and partition. A successful sink delivery must precede the checkpoint attempt. Permit numeric offset gaps; reject decreasing or repeated offsets in a live session. Any source, delivery, validation or commit failure halts the session; restart must consult the actual durable source checkpoint. No automatic retry or silent discard.

## Plan
Engine-owned traits RecordSource, RecordSink and CheckpointStore; generic dependency injection, core value types, no Kafka/cloud/runtime dependencies. Synchronous single-step API deliberately isolates the first testable orchestration contract; revisit async and cancellation before multi-partition integration. DeliveryTracker is not a separate port yet: the single-in-flight execution order provides the local ACK boundary. Topic/group/assignment identity is bound to adapters; adapter integration must prove correct binding, ownership and checkpoint semantics. No payload Debug derivations or raw adapter error strings. Memory usage is not bounded by this API: each owned record may be large, and adapters/native buffers remain to be bounded.

## Tasks / verify
- [x] Add engine crate and three engine-owned ports.
- [x] Add owned record envelope and sequential session.
- [x] Add six deterministic in-memory tests covering ACK order, offset gaps, metadata, delivery/commit ambiguity, wrong partition, duplicate offset and source failure.
- [ ] Confirm Cargo fmt, Clippy, locked tests and all spike regressions.
- [ ] Maintainer review, merge and confirm main green.

No real Kafka adapter, runtime config wiring, broker commits, generation fencing, cancellation, retry or backpressure claim. Existing dependency versions unchanged; lockfile change adds only the local package entry and must pass Cargo --locked.
