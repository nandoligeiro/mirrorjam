# Architecture decision gate — conditional GO proposed
Decision baseline: main commit 0c2c663ee475ab4621efcf20a823c2003a4ef506 (PR #8). All six post-merge workflows completed successfully. Maintainer approval of this PR authorizes the Walking Skeleton only. This is not a broad implementation, production readiness, release, security certification or product-market-fit decision.

## Evidence ledger
| Evidence | Result | Boundaries |
|---|---|---|
| [Increment CI](https://github.com/nandoligeiro/mirrorjam/actions/runs/47550309664) | Pass | Repository checks, not release certification |
| [Assessment spikes](https://github.com/nandoligeiro/mirrorjam/actions/runs/47550309717) | Pass | Local delivered-prefix, stale epoch and admission budget model; no distributed fencing |
| [Kafka client](https://github.com/nandoligeiro/mirrorjam/actions/runs/47550309686) | Pass | Two independent single-node Kafka 4.0.2 clusters; one synthetic binary record with duplicate nullable headers, partition and timestamp |
| [Reliability recovery](https://github.com/nandoligeiro/mirrorjam/actions/runs/47550309743) | Pass | Destination outage, no commit on failed publication, SIGKILL after ACK, eight unique IDs, one intentional duplicate; single partition |
| [Rebalance](https://github.com/nandoligeiro/mirrorjam/actions/runs/47550309681) | Pass | Four partitions, one/two/one consumers in same process, empty topic; no load or late-commit test |
| [Security and native build](https://github.com/nandoligeiro/mirrorjam/actions/runs/47550309715) | Pass | TLS/SCRAM-SHA-256 positive/negative publication on one broker, Linux amd64/arm64 native builds; not secure replication across two clusters or arm64 runtime |
The experimental Rust 1.85.1 / edition 2024 / rdkafka 0.38.0 / Tokio 1 dependency resolution passed. The spike lockfile is generated in CI; exact dependency reproducibility is NOT established. Failed startup and formatting checks in earlier PRs were corrected and rerun, not waived.

## Decision
GO conditional for a minimal local Walking Skeleton, effective only after maintainer review and merge. NO-GO for broad reliable data plane implementation, public release, claimed production SLOs or provider certification until the corresponding gates are satisfied. No new production engine code in this PR.

## Deferred gates (proposed accountable roles; maintainer assigns named owners)
| Gate | Owner role | Evidence required before |
|---|---|---|
| Reproducible dependencies | Build maintainer | Commit actual generated Cargo.lock, locked CI, pinned toolchain and native dependency inventory before workspace integration acceptance |
| Config/schema selection | Core maintainer | Evaluate maintained YAML parser, strict unknown-field rejection, semantic validation and secret redaction before config acceptance |
| Distribution | Release maintainer | Local OCI nonroot runtime, native libraries/CA inventory, Helm lint/template/kind, no Rust on consumer machine before Walking Skeleton acceptance |
| Rebalance/fencing | Engine maintainer | Real multi-member load, revoke/drain deadline, serialized commits, stale completions and actual checkpoint oracle before reliable data plane acceptance |
| Fidelity and retention | Engine maintainer | Tombstones/null vs empty, headers, partitions, timestamps, explicit offset reset/retention failure and fault oracle before reliable data plane acceptance |
| Native memory/backpressure | Runtime maintainer | Live pause/resume, polling, bytes/records including native buffers, RSS soak and oversize policy before operability acceptance |
| Security | Security maintainer | Two secure clusters, mTLS, negative endpoint identity, external secret files, redaction, hardening and vulnerability review before security/deployment acceptance |
| Performance | Runtime maintainer | Benchmark and MM2 comparison with equivalent guarantees, workload and measured SLOs before preview |
| Product | Product maintainer | Interviews (5–8 across >=3 organizations), three incident examples, name/license approval, alternatives and adoption evidence before public preview |
| Compatibility | Release maintainer | Broker version matrix, platform runtime tests, registry/offline distribution, signing/SBOM/provenance and upgrade/rollback before certification/GA |
All existing PRD requirements and unmeasured reference targets remain in force. Any changed target needs a documented decision. Apache-2.0 remains proposed; no release authorization. See [assessment](assessment.md) and [technical assessment plan](technical-assessment-plan.md).
