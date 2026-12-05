# Multi-broker vision — Kafka-first

Maintainer direction: deliver and harden Kafka-to-Kafka first; plan future adapters without premature engine abstraction. This supersedes proposals to block the initial distribution on IBM MQ or RabbitMQ.

## Evolution gates

1. Finish experimental Kafka walking skeleton (OCI, Helm, verification). No production readiness claim.
2. Kafka reliability and production hardening: actual group fencing, bounded native memory, secure client wiring, recovery under fault injection, graceful shutdown and operational evidence.
3. Multi-broker discovery and assessment: IBM MQ from mainframe dedicated integration queues, RabbitMQ classic/quorum queues; evaluate libraries, native dependencies, licensing, platforms and security. Include other queue/log systems as future candidates, not supported products.
4. Prove receive/publish/acknowledge/reject semantics using transactional MQGET/MQCMIT/MQBACK and RabbitMQ manual ACK/NACK and publisher confirms. Target Kafka first. Verify crashes after target ACK before source acknowledgement, ambiguous outcomes, replay/redelivery, poison messages and backpressure. No cross-broker exactly-once.
5. Extract source delivery context, acknowledgement and broker capability contracts from evidence. Preserve Kafka partition/offset invariants and existing config compatibility; version new config. Do not force offsets on queues. No speculative plugin framework or empty crates.
6. Implement IBM MQ and RabbitMQ sources incrementally, with dedicated integration queues, metadata fidelity (MQMD, CCSID, correlation IDs, raw bytes; explicit encoding conversion only), security and operational tests. Assess other directions and brokers separately.

## Distribution
Kafka-first OCI image remains independent of IBM MQ native libraries. Evaluate optional compile-time adapters or separate distribution variants only if evidence, licensing and support constraints require them. Do not bundle or redistribute proprietary clients until rights are verified. One cloud-neutral artifact per approved distribution profile, not per cloud.

## Non-goals
Automatic support for arbitrary queues, generalized transformation/ETL, universal ordering or exactly-once, automatic mainframe certification. No modification of Kafka engine contracts in this increment.
