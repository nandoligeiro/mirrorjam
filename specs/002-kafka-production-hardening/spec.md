# Kafka Production Hardening — H0 decision proposal

Baseline: fdb31579a8af71a3f94d1138a8f3591723a9fc69 (PR #19); nine post-merge workflows passed. See [Walking Skeleton evidence](../001-walking-skeleton/verification.md). Scope: Kafka-first. This is an assessment gate, not a production release.

## Problem
The current CLI is a finite sequential experiment with manual assignment, exclusive ownership as an external prerequisite, plaintext loopback bootstrap addresses, a synchronous checkpoint call, one record per step, no native memory budget or automatic recovery. Config can describe multiple flows and security but runtime cannot execute them. A successful spike or controlled restart is not proof of reliability under faults.

## Reliability requirements
- R01: No source commit beyond the confirmed delivered prefix of the current assignment. Prefix follows delivered record sequence, including legitimate numeric gaps. Never auto-commit or auto-store.
- R02: Source and destination identities and topology must be validated before enabling data movement; reject known cycles, same-cluster aliases and mismatched partition counts. Define supported advertised endpoint trust boundary; never claim bootstrap validation alone constrains all broker connections.
- R03: Preserve raw key/payload, null versus empty, ordered duplicate headers, partition mapping and timestamp where broker policy supports it. Preprovision target topics; do not silently create or transform records.
- R04: Treat uncertain delivery or commit as ambiguous. Do not advance progress from queue admission. Stop or recover from independently observed durable checkpoint; duplicates permitted after ACK-before-commit failure. Never silently reset an expired checkpoint.
- R05: Real group membership, assignment-scoped ownership, monotonic serialized commits, bounded revoke/drain and stale-result rejection. Local epochs alone do not fence broker-issued requests. No concurrent manual assignment for a group.
- R06: Explicit global/per-flow/per-partition record and byte budgets including native buffering, in-flight ownership, oversized message policy and bounded retries. Maintain poll/heartbeats when lanes pause; do not silently discard.
- R07: Continuous lifecycle with bounded shutdown, no new admissions after stop, readiness reflecting actual runtime state, controlled recovery and fair isolation across independent flows.
- R08: Independent authenticated source and destination connections; TLS hostname/CA verification, mTLS and SCRAM; PLAIN only over TLS if enabled. No downgrade, credentials in YAML, raw client diagnostics or payload leakage. External secret references only.
- R09: Read-only doctor diagnostics, confirmed delivery/commit metrics, lag with documented semantics, latency histograms, bounded cardinality and failure classifications.
- R10: Non-host-network deployment, nonroot workload, immutable distribution, supply-chain evidence and upgrade/rollback tests. No public release or external pilot without approval.

Original FR/DIST requirements remain authoritative. No multi-broker adapter, cross-cluster exactly-once, active-active or universal ordering across failures. No production SLO claims until measured.

## Acceptance
H0 acceptance requires baseline and gap evidence, threat model, proposed ADR decisions, staged backlog and independent fault-test oracle design; maintainer merge and green main authorize only the next H1 bounded slice. Each subsequent package requires its own specification and verification. Actual reliability acceptance requires implemented gates and real broker tests; all deferred gates stay open.
