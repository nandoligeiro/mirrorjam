# H8 — Operational hardening and controlled release

## Evidence at entry
H7 passed all PR workflows, including the classic Kafka stale-generation broker oracle, mixed Kafka 3.9.1/4.0.2 fixtures and bounded performance smoke. Main validation remains required. The expired native consumer fixture intentionally retains its resources until process exit; this is not a production lifecycle solution.

## Increments
1. Bound group commit observation: one outstanding commit, explicit callback result, no retry of ambiguous outcomes, sticky halt on timeout or assignment loss. Test real broker and deterministic missing/late callback behavior. No callback may advance durable local ownership after halt.
2. Bound process shutdown: run the native owner under an independently supervised process deadline; verify normal close, stuck native destruction, exit status, durable offset and replay. Do not leak native consumers in a long-lived process or claim that thread cancellation interrupts native calls.
3. Secure runtime activation: explicit typed configuration, credential source, identity and external egress prerequisites, per-flow isolation, fail-closed admission, readiness and bounded operational shutdown. No plaintext fallback.
4. Release evidence: verify exact workflow identities, approved source SHA, digest-pinned base materials, independently validated image archive identities, high/unknown finding disposition. Do not weaken critical or unknown release gates.
5. Controlled publication: explicit maintainer authorization and protected environment; tested archive promotion to immutable platform manifests and index, signature and build provenance bound to digests, chart validation and rollback. No publication in this PR without separate authorization.
6. Sustained workload: bounded configurable duration, resource and latency measurements, independent record/checkpoint oracle, outage and recovery, documented environment and limits. No production SLA from CI smoke.

## Acceptance and stop conditions
Each increment needs exact-head CI and appropriate real-broker evidence. Unknown commit outcomes halt rather than retry or skip. A supervisor deadline must not depend on the blocked native thread. No production-ready claim until authenticated runtime and active deployment, shutdown, security, release and sustained-load gates pass. If scope becomes unsafe to combine, split into follow-up PRs rather than weaken gates.
