# Architecture decisions — proposed for conditional Walking Skeleton GO
See [gate and evidence](../../discovery/architecture-decision-gate.md) and [target architecture](../target-architecture.md). Maintainer merge of the gate PR accepts these decisions for the limited skeleton scope; no production certification.

| ID | Decision | Rationale / alternatives / remaining gate |
|---|---|---|
| ADR-001 | Rust + rdkafka candidate | Native builds and broker smoke passed; prefer over JVM/Connect for exploring resource control, at cost of FFI and maintenance. Lockfile, memory and compatibility gates remain. No superiority claim. |
| ADR-002 | At-least-once | Cross-cluster atomicity not assumed. Crash replay verified; duplicates accepted, no exactly-once claim. |
| ADR-003 | Source group offsets | Kafka stores checkpoint; no external database or offset translation in P0. Durable checkpoint oracle passed in isolated recovery. |
| ADR-004 | Preserve partitions | Preprovision compatible destination; reject incompatible topology. Single-partition fidelity proven; failure ordering not guaranteed. |
| ADR-005 | Modular worker, engine-owned ports | Prefer local modular runtime over distributed control plane; dependency direction specified in target architecture. |
| ADR-006 | Strict static versioned config, explicit topic mapping | Predictable and auditable; regex automation deferred. Maintained YAML parser/schema still requires evaluation. |
| ADR-007 | Per-cluster auth adapters and capability checks | TLS/SCRAM-SHA-256 fixture passed; no silent security downgrade. mTLS, OAuth, cloud auth and two-cluster secure replication gates remain. |
| ADR-008 | Build once, deploy anywhere | Native amd64/arm64 builds passed; OCI runtime and Helm/kind not yet tested. Registry paths proposed, publication requires approval. |

Revisit any ADR when evidence contradicts its assumptions. Preserve prior decision history via Git; document consequences and changed scope.
