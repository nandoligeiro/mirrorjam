# Walking Skeleton verification — proposed conditional acceptance

Baseline: main b08c452d412937f6ea8289cfbc3a360972900aa5 (PR #18). Nine workflows completed successfully. This ledger records observed baseline CI conclusions and reviewed repository contracts; it is not a new independent benchmark or security audit. PR #19 must itself pass all nine workflows and be reviewed, then main must be green. No release or public artifact approval.

## Evidence ledger

| Workflow | Baseline run | Verified scope / limitations |
|---|---|---|
| Increment CI | [47572401757](https://github.com/nandoligeiro/mirrorjam/actions/runs/47572401757) | Repository baseline, rustfmt, locked metadata, Clippy, workspace tests |
| Assessment spikes | [47572401779](https://github.com/nandoligeiro/mirrorjam/actions/runs/47572401779) | Local delivered-prefix and admission model, not distributed fencing |
| Kafka client spike | [47572401663](https://github.com/nandoligeiro/mirrorjam/actions/runs/47572401663) | Native client and binary fidelity experiment |
| Recovery spike | [47572401788](https://github.com/nandoligeiro/mirrorjam/actions/runs/47572401788) | Target outage and ACK-before-checkpoint SIGKILL experiment; not product runtime recovery |
| Rebalance spike | [47572401790](https://github.com/nandoligeiro/mirrorjam/actions/runs/47572401790) | Empty-topic group assignment exercise; no in-flight fencing |
| Security/native build spike | [47572401739](https://github.com/nandoligeiro/mirrorjam/actions/runs/47572401739) | TLS/SCRAM positive/negative spike; not two secure product clusters |
| Product E2E | [47572401657](https://github.com/nandoligeiro/mirrorjam/actions/runs/47572401657) | Real two-cluster, one-partition product replication, fidelity and controlled restart |
| OCI image smoke | [47572401719](https://github.com/nandoligeiro/mirrorjam/actions/runs/47572401719) | Native AMD64/ARM64 image/CLI smoke; actual replication/restart AMD64 only |
| Helm and Kind | [47572401705](https://github.com/nandoligeiro/mirrorjam/actions/runs/47572401705) | Lint/schema/render, local validation Job, two sequential replication Jobs, target records and source checkpoint, cleanup |

## Requirement traceability
Status describes scope actually evidenced, not full PRD acceptance.

| Requirement | Status | Evidence / missing work |
|---|---|---|
| FR-01 strict versioned configuration | Experimental pass | Config crate and locked unit tests; production secret resolution not implemented |
| FR-02 isolated flows | Open | Multiple flows can be described; runtime accepts exactly one |
| FR-03 binary fidelity | Partial | Product E2E covers null/empty, keys, headers, timestamp; wider compatibility and fault cases open |
| FR-04 partition preservation | Partial | Partition zero only, preprovisioned single-partition topics |
| FR-05 confirmed delivery before checkpoint | Partial | Sequential engine and E2E; distributed stale-generation rejection missing |
| FR-06 crash/restart/rebalance | Partial | Controlled product restart; separate recovery/rebalance spikes; product fault matrix open |
| FR-07 bounded resources | Open | Single step is not a native byte/RSS bound; admission model spike only |
| FR-08 retry/backpressure | Open | Fail-stop runtime, no automatic retry/pause/resume |
| FR-09 shutdown | Open | No SIGTERM drain or hard cancellation of native calls |
| FR-10 topology safety | Partial | Config checks known topology; actual broker identity/advertised addresses not verified |
| FR-11 CLI and telemetry | Partial | validate/run/version/help and basic loopback HTTP; doctor missing; lag and delivery latency missing |
| FR-12 secure connectivity | Open for product | TLS/SCRAM spike only; runtime explicitly plaintext |
| FR-13 reset/retention | Partial | Explicit earliest/latest and checkpoint range validation; fault/retention oracle open |
| FR-14 compatibility | Open | Kafka 4.0.2 fixture; broader broker/runtime matrix not established |
| DIST-01 local Helm smoke | Experimental pass | Kind jobs using locally built image, no Rust installation on consuming host; disposable hostNetwork fixture |
| DIST-02 multiarch distribution | Partial | Native image and CLI tests both arches; no published index, ARM64 replication unverified |
| DIST-03 offline/mirror | Open | No published or offline mirrored artifacts |
| DIST-04 nonroot/secrets | Partial | Nonroot read-only smoke, credentials not wired |
| DIST-05 scaling/rollback | Open | One finite job; no safe multi-replica support |
| DIST-06 supply chain | Open | No digest-pinned bases, SBOM, signatures or provenance evidence |
| DIST-07 Helm lifecycle | Partial | Lint/schema/install/uninstall; in-place upgrade/rollback not supported |
| DIST-08 quickstart time | Open | Steps documented, under-ten-minute target not measured |

## Architecture review
Reviewed workspace manifests: core has no third-party dependencies; engine depends only on core; Kafka adapter depends on engine/core plus rdkafka and Tokio; config depends on Serde and yaml_serde; observability depends on engine, Axum and Tokio; CLI composes all five. Six actual crates, management integrated in observability. No dependency from core/engine to broker, HTTP or cloud SDKs. Kafka-specific partition and offset contracts intentionally retained; no generalized plugin system. This is a manifest-level review, not proof of all semantic invariants.

## Conditional gate
Recommend accepting the bounded experimental Walking Skeleton with FR-01/DIST-01 within their stated scope, and FR-11 partial. Record doctor as an explicit carry-forward rather than quietly changing original acceptance. Maintainer merge approves this scope exception and authorizes preparation of Production Hardening assessment only, not broad implementation or production use. If the maintainer rejects the exception, implement doctor before closing the skeleton. All other original PRD targets and deferred gates remain open unless independently evidenced. No public release, market validation, provider certification or measured SLO. See [production hardening assessment proposal](../../docs/discovery/production-hardening.md).
