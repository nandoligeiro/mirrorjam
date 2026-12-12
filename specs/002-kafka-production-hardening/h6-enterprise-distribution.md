# H6 — enterprise distribution

## Increment plan
1. Management: continuous runtime loopback health, readiness and Prometheus. Integrate group counters through a typed snapshot, no broker I/O on HTTP threads.
2. Runbooks: ambiguous writes, retained offsets, admission failures, broker outages, lag interpretation, TLS and retention.
3. Kubernetes: non-host-network workload with explicit lifecycle, least privilege and resource limits. Keep actual replication disabled until secure remote composition and fencing gates are satisfied.
4. Helm: explicit modes, strict schema, no secrets in values, digest pinning for release artifacts, immutable configuration strategy.
5. Supply chain: reproducible locked build, amd64/arm64 verification, GHCR distribution, SBOM, provenance and signature verification. Publication requires maintainer release approval.
6. Upgrade and rollback: verify actual durable checkpoints, eligible record fidelity and duplicate accounting across supported versions and orchestration.

## Mandatory gates
PR #36 main and PR: eleven workflows passed. Existing local group integration is experimental; remote runtime, broker-level stale commit fault, prolonged saturation and measured RSS are unresolved. Do not market a Deployment template as production replication. Preserve all existing workflows and exact-head preflight. Do not enable remote plaintext or bypass DNS/identity controls. Production deployment and release are separate approvals.

## Management first slice
Expose existing sequential continuous runtime telemetry with optional loopback listener in Unix signal mode; preserve existing stdin and signal invocation behavior. No new public bind address or mutating endpoint. HTTP remains responsive during broker calls. Readiness false before initialization and after failure/drain. Add regression coverage in disposable fixture. Group runtime telemetry remains a separate integration task until composed into CLI.
