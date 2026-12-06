# Tasks — H0 and proposed implementation backlog

- [x] Confirm PR #19 merge baseline and all nine main workflows.
- [x] Review actual config, runtime and Kafka adapter against original FR/DIST gaps.
- [x] Document reliability invariants, threat model, architecture candidates and fault oracle.
- [x] H0 review: PR #20 merged and main 9/9 green. Maintainer accepts priorities and proposed direction. Named owner assignments, exact compatibility patches and external product research remain open.

## Proposed sequence (PR numbers are indicative, not reserved)
| Slice | Scope | Gate |
|---|---|---|
| H1a / PR #21 | [Typed secure connection policy](h1a-secure-policy.md), secret references, negative config tests, no remote run | No insecure downgrade or credential output |
| H1b / PR #22 | [TLS adapter and two-broker fixture](h1b-tls.md); advertised endpoint policy and v1alpha2 composition remain follow-up gates | F08/F12 for supported modes, independent ACL/identity evidence |
| H1c.1 / PR #23 | [Typed authenticated client and environment credential resolution](h1c-auth-policy.md) | Unit mapping and rejection tests |
| H1c.2 / PR #24 | [Real mTLS/SASL mixed broker integration and negative controls](h1c-auth-integration.md) | Secure mode matrix and secret redaction |
| H1c.3a / PR #25 | [v1alpha2 composition and mounted secret files](h1c-secret-composition.md) | Offline composition and bounded credential tests |
| H1c.3b | [Startup endpoint admission and controlled mounted credential renewal](h1c-endpoint-rotation.md) | Exact-head preflight and real rotation evidence |
| H1c.3c | [Declarative admission and isolated egress evidence](h1c-egress-trust.md) | Partial: [integrated native Kafka egress](h1c-native-egress.md), dynamic DNS/metadata/reconnect and deployment evidence remain mandatory before remote runtime |
| H2a | Read-only doctor, lifecycle model, supervised poll/cancel spike | No mutation, bounded shutdown evidence |
| H2b | Continuous single-owner runtime with safe stop/restart | F01-F04/F07/F11; no multi-replica claim |
| H3a | Real group ownership and per-lane delivered-prefix coordination | F05 with actual stale commit oracle |
| H3b | Multi-partition / member load and fencing | F06, no missing eligible IDs |
| H4a | Byte/record admission, native budgets, oversize and pause/resume | F09 |
| H4b | Classified retries and multi-flow isolation | F01/F02/F10; no silent discard |
| H5 | Accurate operational metrics and runbooks | Independent metric oracle, bounded labels |
| H6 | Non-host-network deployment and supply-chain hardening | F14; upgrade/rollback, SBOM/signatures |
| H7 | Compatibility, fault/soak benchmarks and preview assessment | F13; original PRD and external product gates |

Each slice is independently specified before coding, with human review. H0 merge authorizes H1a only; subsequent risky choices require evidence and review. No automatic release, no production certification, no IBM MQ/RabbitMQ implementation in this phase. Doctor is carried forward from PR #19.
