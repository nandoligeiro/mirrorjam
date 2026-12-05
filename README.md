# MirrorJam

**Reliable Kafka replication, anywhere.**

Cloud-neutral Kafka-to-Kafka replication engine built in Rust, designed for explicit delivery semantics, bounded resources, security and operational visibility.

Early development: no production release, measured performance or certified cloud support. Proposed MVP: unidirectional partition-preserving at-least-once replication with possible duplicates, source group checkpoints and no mandatory external database. Cross-cluster exactly-once and automatic application failover are non-goals.

Distribution targets: one multiarch OCI image, separate OCI Helm chart and standalone binaries. No artifacts published yet.

See [Ideation](docs/discovery/ideation.md), [Assessment](docs/discovery/assessment.md), [Roadmap](docs/roadmap.md), and [walking skeleton draft](specs/001-walking-skeleton/spec.md). Development follows specification-driven incremental PRs with human review.
