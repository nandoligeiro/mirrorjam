# H7 — release readiness

PR #37 and its merge commit passed all eleven workflows. The chart standby is not a replication deployment.

## Six increments
1. Secure subscribed runtime: compose typed source and target identities, mandatory exact endpoint sets and administrator DNS pins, verify both native clients at admission boundaries. Require external egress enforcement; no CLI remote enablement until native integration proves both directions.
2. Distributed fencing: real broker stale-generation and in-flight rebalance fault oracle; independently verify durable offsets and eligible target IDs, including permitted duplicates.
3. Compatibility: explicitly tested broker/client versions and authentication mechanisms; no blanket Kafka compatibility statement.
4. Performance: bounded memory and queue evidence, throughput, latency, prolonged saturation/outage and recovery; report resources, workloads and distributions, not estimated results.
5. Distribution: publish only approved and tested immutable artifacts to GHCR; verify SBOM, vulnerability disposition, signature and provenance. Explicit release authorization required.
6. Assessment: trace remaining fault matrix and requirements to evidence; distinguish experimental preview from production readiness.

## Initial slice
Keep plaintext fixture unchanged. Add an experimental authenticated subscribed adapter requiring distinct cluster identities and complete endpoint/DNS policy. Revalidate source and sink on explicit boundaries; sticky halt on failure. Do not imply that application DNS/metadata checks constrain native socket connections. Bound assignment resolution by a total deadline rather than 256 independent maximum timeouts. Existing group ownership is not proof of broker fencing. No remote CLI switch or chart activation in this slice. Preserve all eleven quality gates.
