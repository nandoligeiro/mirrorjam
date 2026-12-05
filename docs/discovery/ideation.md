# Ideation — MirrorJam v0.2
Status: proposed; source: maintainer-supplied PRD dated 2026-12-05. This is an English working extract, not a replacement for the full PRD.

Reliable Kafka replication, anywhere. Platform engineers, SREs, integration engineers, security engineers and architects need predictable cross-cluster data movement for migration, regional distribution and consolidation. Hypothesis: a lightweight declarative Rust worker with explicit delivery semantics and actionable diagnostics reduces operational burden. Rust performance and cost advantages are unproven.

MVP: unidirectional Kafka-to-Kafka, multiple isolated flows, explicit topic mapping, binary fidelity, partition preservation, at-least-once, source consumer-group checkpoints, bounded buffers, retry, CLI, metrics, YAML, container and Helm. Preprovision topics. TLS/mTLS/SCRAM; PLAIN only with TLS.
Non-goals: cross-cluster exactly-once, active-active, automatic application failover, offset translation, ACL/schema replication, other brokers, transformations, mandatory UI or external database.

Discovery gate: interview 5–8 professionals from at least 3 organizations; collect load, topology, SLA, security and costs; reproduce three incidents; compare MM2 and a managed alternative. Record objections and go/no-go. No interviews or benchmarks completed.
Success hypotheses: three external quickstart teams, two authorized pilots, 80% self-service completion, zero silent loss in eligible tests, measured recovery/diagnosis and baseline cost. Name, license and market validation remain open.
