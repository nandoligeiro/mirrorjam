# Kafka adapter slice

## Specify
Experimental manually assigned single-partition source and checkpoint adapters and a synchronous target adapter. Preserve owned record metadata and use actual delivery reports before engine checkpoint. Disable automatic commit/store, fail closed on offset reset, use read_committed and idempotent producer with acks=all. No user-facing run command.

## Plan
Reuse rdkafka 0.38.0 and native TLS build features from the assessment. Use BaseConsumer shared by source/checkpoint in a single thread and a private Tokio runtime for the blocking sink. Explicit start offset and exclusive group ownership are caller prerequisites. Manual assignment does not establish group generation fencing; this experimental adapter must not be used concurrently for a source group. Production group ownership, durable restart discovery, timeout/cancellation of sync commits, bounded native buffers, secure client configuration, cluster identity and multi-partition scheduling are later gates. Plaintext disposable brokers only. Error strings from librdkafka are not returned through ports; native logging redaction still needs verification.

## Tasks / verify
- [x] Add adapter crate and dependency wiring.
- [x] Generate and commit actual Cargo.lock in CI; remove temporary diagnostic (run 47557597343).
- [ ] Add and verify two-broker integration through engine (before enabling run command).
- [ ] Verify fmt, clippy, locked tests and regression workflows.
- [ ] Maintainer review and merge.
