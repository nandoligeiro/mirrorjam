# MirrorJam operational runbook — experimental local runtime

## Supported boundary
Only the existing single-owner local CLI path is operable through these commands. The subscribed group adapter is tested separately; it is not composed into the CLI. No remote production deployment, automatic failover or exactly-once guarantee. Do not run competing manually assigned instances.

## Start and observe
Validate the YAML offline, then run doctor against disposable loopback brokers. Doctor checks metadata and checkpoint bounds; it does not prove write authorization or exclusive ownership.

```sh
mirrorjam validate config.yaml
mirrorjam doctor --config config.yaml
mirrorjam run --config config.yaml --experimental-local --continuous --signals --management-port 9090
```

From the same host/network namespace, GET /healthz, /readyz and /metrics on 127.0.0.1:9090. Health is listener liveness, not broker health. Readiness indicates initialized/not halted, not fresh broker connectivity. Counters are process-local and reset on restart. Group adapter lag is high watermark minus durable offset (not eligible record count); it is not yet exported by the CLI. Never interpret unavailable lag as zero. Compare broker checkpoints independently.

## Incidents

| Symptom | Action |
|---|---|
| Delivery or commit ambiguous | Stop the affected session. Verify durable source checkpoint and destination contents independently. Restart only from confirmed retained source position; account for duplicates. Never advance offsets to silence lag. |
| Source offset outside retained range | Halt; inspect low/high watermarks and retention. Escalate missing-data risk to source owner. Do not auto-reset. |
| Oversize record (group adapter) | Preserve checkpoint; inspect configured admission ceiling and broker limits. Agree a supported size or remediation with data owner. No silent discard. |
| Target outage | Diagnose broker connectivity and authorization; preserve durable progress; recover after target health is restored. |
| TLS, identity or DNS rejection | Check trusted CA, expected identity, endpoint policy and mounted secret rotation. Do not disable hostname verification or bypass egress policy. |
| Increasing lag | Compare independent source high watermark and committed position; inspect target confirmation latency, source and target broker health, and resource saturation. |
| SIGTERM | Allow supervised drain. Exit 124 indicates deadline escalation; exit 2 indicates failure. Inspect durable checkpoint before restarting. |

## Retention and timestamps
Replication preserves source timestamps. Target retention may delete historical records even immediately after delivery. Align retention with replay/backfill requirements; obtain approval from data owners. Infinite retention used in disposable regression topics is not a production default.

## Operational evidence
Record artifact digest, time, sanitized configuration version, checkpoint bounds, source/target counts and incident outcome. Never capture secrets or payloads in logs. Escalate unexplained missing IDs, ambiguous checkpoints, or stale ownership before resuming. Production runbooks, SLOs, alerts, upgrade/rollback and security approvals remain release gates.
