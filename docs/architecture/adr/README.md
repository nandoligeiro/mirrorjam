# Proposed architecture decisions
No ADR below is accepted yet; validate during Assess.

| ID | Proposal | Trade-off |
|---|---|---|
| ADR-001 | Rust + rdkafka | Resource control vs FFI and learning curve |
| ADR-002 | At-least-once | No cross-cluster atomicity; duplicates possible |
| ADR-003 | Source group offsets | No business consumer offset translation |
| ADR-004 | Preserve partitions | Restricted topology; order only in normal operation |
| ADR-005 | Modular worker, no external control plane | Simplicity vs central governance |
| ADR-006 | Static config and preprovisioned topics | Predictability vs automation |
| ADR-007 | Auth adapters and capability checks | Larger certification matrix |
| ADR-008 | Build once, deploy anywhere | Multiarch build/test cost |

ADR-008: one official OCI image index (Linux amd64/arm64), separate OCI Helm chart, GHCR paths ghcr.io/nandoligeiro/mirrorjam and oci://ghcr.io/nandoligeiro/charts/mirrorjam proposed; no artifacts published. Support registry mirrors, offline use and external secrets. Preview publication requires maintainer approval.
