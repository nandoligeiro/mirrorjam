# Kafka Production Hardening — discovery and assessment proposal

Status: proposed. Scope: Kafka-to-Kafka first; IBM MQ and RabbitMQ remain future assessed adapters. Acceptance of the Walking Skeleton does not authorize all hardening work. Each increment requires a spec, plan, tasks, verification and maintainer review.

## Ordered risk-driven work packages
| Package | Goal | Gate evidence |
|---|---|---|
| H0 Assessment | Baseline real risks, workload and threat model; choose client/runtime strategy | Explicit approval, owners, prioritization and dependency review |
| H1 Secure connection foundation | Distinct broker identity, advertised endpoint validation, source/target TLS/SASL and external secrets | Two secure clusters, wrong CA/identity/credentials rejected, redaction and no plaintext downgrade |
| H2 Continuous lifecycle | Bounded polling and cancellation, doctor diagnostics, fail-closed start/recovery, SIGTERM | Actual daemon tests, hard deadlines or documented native limits, no commit beyond confirmed prefix |
| H3 Group ownership | Real membership and generation fencing; multi-partition scheduling and serialized commits | Multi-member live load, stale completion/commit fault matrix, checkpoint oracle; no gap in eligible records |
| H4 Resource and failure controls | Global/per-lane byte and record budgets including native buffers; pause/resume, retries with jitter, oversize/poison policy, isolation | Outage/slow sink, fair flow scheduling, heartbeat health, RSS and recovery soak |
| H5 Operational visibility | Accurate lag/delivery latency, diagnostics, readiness and failure alerts, runbooks | Broker-state oracle, bounded cardinality, no secret/payload disclosure |
| H6 Deployment and supply chain | Non-host-network deployment, secrets, probes, resource controls, upgrades/rollback, immutable OCI and Helm | Native multiarch replication, cluster scale tests, dependency inventory, SBOM/signature/provenance and vulnerability gate |
| H7 Performance and preview | Equivalent-guarantee MM2 comparison and compatibility evidence | Reference workload and independent oracle; documented product/market and release approval gates |

Sequence is proposed, not fixed PR numbering. H1/H2 may need to be split; no uncontrolled remote plaintext mode as a shortcut to continuous operation. Fencing and byte budgets must precede multi-replica availability claims. Preserve original FR/DIST requirements and reference targets.

## Unmeasured acceptance hypotheses
Carry forward the assessment targets: 1M eligible retained records with zero missing under faults; p95 <= 1s at 10k messages/s, 1 KiB, 12 partitions, same region; >=10k messages/s per 2 vCPU / 512 MiB worker using TLS; RSS p99 <=400 MiB during 24h soak; recovery <=60s after destination health; 99.9% availability objective pending SLI definition; no untreated exploitable high/critical findings; first replication <=10min. These are not observed results or commercial SLA. MM2 comparison must use equivalent guarantees/settings and >=3 runs.

## Before broader implementation
Assign owners, define failure injection and broker compatibility matrix, confirm deployment/security boundaries and workload, document ADRs and obtain explicit H0 go/no-go. No published releases, external pilots or production claims without corresponding approval and evidence. Apache-2.0 is still proposed. See [original architecture gate](architecture-decision-gate.md), [assessment](assessment.md), [multi-broker vision](../architecture/multi-broker-vision.md).

## H0 detailed gate

See [specification](../../specs/002-kafka-production-hardening/spec.md), [plan and threat model](../../specs/002-kafka-production-hardening/plan.md), [fault matrix](../../specs/002-kafka-production-hardening/fault-matrix.md) and [backlog](../../specs/002-kafka-production-hardening/tasks.md). H0 approval authorizes only the first secure connection policy slice; no reliability or production claims are granted by documentation alone.
