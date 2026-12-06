# Plan — staged reliability engineering

## Architecture direction (proposed)
Keep the six-crate dependency structure. No speculative multi-broker abstraction. Retain rdkafka 0.38.0 and Tokio baseline for assessment; review supported versions and vulnerabilities before production acceptance. Keep existing experimental path and regression tests until the replacement is independently proven.

H1: typed connection/security configuration and secret resolution in infrastructure/composition boundary; no arbitrary native client option passthrough. Native TLS/SASL settings are constructed from allowlisted typed settings. Verify actual cluster identity and endpoint trust policy before remote replication. Start with secure two-broker fixture and negative controls before exposing a new run path. Separate mTLS and SCRAM/PLAIN slices if necessary. Do not enable remote plaintext.
H2: propose one supervised poll owner per flow with dedicated native client ownership, bounded channels and cancellation-aware control loop; compare BaseConsumer dedicated thread versus StreamConsumer integration under live heartbeat and shutdown tests. Do not run existing blocking producer runtime inside an async executor. Async delivery confirmation may complete out of order; commit only current-epoch delivered prefix. Native blocking calls require explicit deadlines and isolation evidence. Doctor read-only (no consume/produce/commit/topic creation); report checks as supported, failed or not tested.
H3: actual group subscription and assignment lifecycle, per-partition lane with initially one in-flight record, epoch tokens and serialized commit coordinator. Investigate broker generation fencing and revoke timing using real fault tests; do not assume a local token prevents broker-side stale commits. No scale-out before evidence.
H4: admission leases for application bytes/records plus explicit native producer/consumer limits and protocol oversize allowances. Measure actual RSS; queue config alone is not a hard bound. Maintain polling while paused; capped exponential backoff with jitter for classified transient failures, fail closed for permanent/ambiguous outcomes until durable state is resolved. Independent flow isolation.
H5: lifecycle state machine and operational metrics. Track confirmation latency, broker-derived lag (specify high watermark vs last stable offset semantics), no high-cardinality message IDs or secrets. H6: replace experimental Job with supervised Deployment only after H2-H4. H7: benchmark and compare with equivalent MM2 guarantees, not headline throughput.

## Threat model
| Boundary / threat | Control and verification |
|---|---|
| Untrusted bootstrap or advertised address, cluster alias | TLS endpoint identity, expected cluster identity, explicit network trust/egress policy; adversarial alias/advertised endpoint tests; no insecure fallback |
| Credentials in config, env, native logs or diagnostics | External bounded secret resolution, file permission checks where supported, redacted errors and canary secret scan; rotation documented and tested |
| Malicious or oversized record | Bounded admission/copy/native buffers, reject or pause without checkpointing, no payload parsing or logging by default |
| Unauthorized read/write/commit | Separate principals and topic/group-scoped ACLs; negative permission tests, no topic creation |
| Stale owner after rebalance | Generation-aware coordination and independent broker checkpoint oracle |
| Destination outage or process crash | Explicit ambiguity handling, durable checkpoint recovery and duplicate accounting |
| Supply-chain compromise | Locked dependencies, pinned base digests, native inventory, SBOM, provenance, signature and vulnerability review |
| Shared runtime failure | Per-flow budgets and lifecycle isolation; resource saturation and shutdown tests |

No security certification implied. Named accountable owners remain to be assigned by maintainer; suggested roles: security, runtime/engine, release, product.

## Compatibility and reference workload
Baseline fixture Kafka 4.0.2 only; maintain this regression. Candidate additional matrix: Kafka 3.x selected supported patch and 4.x selected supported patch; exact releases and client protocol support require research and approval in H1/H7. Linux amd64 and arm64 native runtime; ARM64 replication remains open. No cloud provider certification. Reference: 12 partitions, 1 KiB, 10k msg/s, TLS, 2 vCPU/512 MiB, same region; 1/10/100 KiB comparative runs, at least three per scenario. Preserve original unmeasured 1M fault / p95 / RSS / recovery / availability / quickstart targets.

## Tooling
Before code PRs, verify pinned Rust/native toolchain available for local preflight; otherwise remote draft validation with generated lock and fmt evidence, no weakened gates. Prefer reproducible development environment as a separate bounded increment. Keep all nine existing workflows.
