# Target architecture — staged proposal
Scope: cloud-neutral Kafka-to-Kafka modular worker. No control plane, mandatory external store, CRD or provider SDK in the core. Proposed boundaries for the Walking Skeleton; split or combine only with an ADR and dependency review.

```mermaid
flowchart LR
  S[Source Kafka] --> K[Kafka adapter]
  K --> E[Engine]
  E --> K
  K --> T[Target Kafka]
  E --> C[Core invariants]
  CLI[CLI composition root] --> E
  CLI --> K
  CLI --> CFG[Config]
  CLI --> O[Observability]
  CLI --> M[Management]
  E --> P[Engine-owned ports]
  K --> P
```

## Dependency direction
- mirrorjam-core: domain values, delivery/offset rules; no Kafka, Tokio, HTTP or cloud SDK dependency.
- mirrorjam-engine: orchestration, engine-owned ports and runtime lifecycle; depends on core. Tokio candidate for runtime.
- mirrorjam-kafka: implements engine ports using rdkafka; depends on engine/core, never the reverse.
- mirrorjam-config: strict versioned configuration; no secret resolution side effects in parsing. YAML parser pending evaluation.
- mirrorjam-observability: tracing/metrics implementation; bounded label cardinality and no record payloads.
- mirrorjam-management: health/readiness/metrics HTTP adapter; Axum candidate, no mandatory public ingress.
- mirrorjam-cli: composition root and validate/doctor/run/version. Owns wiring and shutdown; clap candidate.
Use only boundaries needed by the current slice; empty crates are not evidence of architecture. Cargo workspace with resolver 3 and edition 2024 candidate; toolchain/versions pinned and actual lockfile committed before acceptance. Rust 1.85.1 is the proven spike baseline, not a permanent MSRV pledge.

## Data plane contract
Explicit flow and partition mapping, target delivery ACK before source checkpoint, auto commit/store off. Track delivered sequence per assignment epoch, not numeric offset contiguity. Serial monotonic commit requests; local epoch fencing alone cannot prevent already-issued broker requests. One in-flight record per partition in initial smoke; bound admission globally and per lane. A failure between delivery and checkpoint may replay. No cross-cluster exactly-once or strict ordering across failures. Never silently drop an eligible retained record; fail closed on ambiguous/permanent errors. Separate source and destination security settings.

## Distribution
One logical OCI image index for Linux amd64/arm64 and separate OCI Helm chart proposed at ghcr.io/nandoligeiro/mirrorjam and oci://ghcr.io/nandoligeiro/charts/mirrorjam. Local nonroot image and kind smoke first; no publication in the Walking Skeleton. External secret mounting and CA trust, no real credentials in examples. Build once, promote immutable digest; releases and public registry publication require explicit maintainer approval.

## Evolution boundary

The current engine remains Kafka-specific where offset and partition semantics require it. Future broker-neutral contracts will be extracted after concrete IBM MQ and RabbitMQ assessment. See [Kafka-first multi-broker vision](multi-broker-vision.md).
