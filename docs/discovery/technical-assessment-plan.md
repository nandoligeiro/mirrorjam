# Technical assessment execution plan
Status: proposed; no spikes or interviews completed. Source: PRD v0.2.
## Evidence gates
| Spike | Evidence required |
|---|---|
| Native Kafka client | Reproducible locked Rust/rdkafka build, TLS/SCRAM handshake against two synthetic Kafka clusters, native dependency inventory; amd64 and arm64 separately |
| Commit tracker | Deterministic tests for delivered-sequence gaps, out-of-order acknowledgements, stale epochs, monotonic commits and crash after destination acknowledgement |
| Rebalance | Revocation deadline, no late commits, bounded drain; explicitly report possible duplicates and ordering limitations |
| Memory | Measure RSS including native buffers, enforce global and per-partition byte/record limits while maintaining poll/heartbeats |
| Distribution | Local OCI runtime with TLS/CA/native libraries, Helm installation in kind, runner availability and cost |
| Market and product | Name/license review, 5–8 interviews across >=3 organizations, MM2 and managed alternative comparison |
Each spike records hypothesis, setup, versions, commands, results, limitations and decision. Failures are findings, not reasons to silently weaken invariants.
## Decision gate
Maintainer reviews evidence, open questions and ADR-001 through ADR-008 before approving broad implementation. License Apache-2.0 remains proposed. No cloud certification or release authorized by this plan.
