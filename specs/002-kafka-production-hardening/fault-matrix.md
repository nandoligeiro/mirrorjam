# Reliability verification — independent oracle design

Proposed tests, not executed in H0. Use disposable two-cluster fixtures, synthetic records, explicit source group, preprovisioned topics, no production data. Record seed, configuration, artifact SHA, workload, fault injection point, observations, and raw test result. Distinguish process-local metrics from broker state.

## Oracle
Assign a unique synthetic ID to each produced record, including explicit binary metadata fixtures. Independently consume source eligible committed records and destination records by partition using separate verification groups/manual read-only sessions; never commit the replication group from verifier. Capture source retained bounds and checkpoint at controlled quiescent boundaries. Define the expected set from the declared reset policy and read_committed source view. For each lane check no checkpoint passes the first undelivered eligible record; use observed sequence, not numeric contiguity. Verify target fidelity and partition identity. Compute missing IDs, duplicates and unexpected IDs independently; duplicates are reported, not treated as missing. For ambiguous broker responses, use broker observations, not a local success flag. Do not claim a negative result from timing alone; synchronize fault hooks with bounded test deadlines.

| ID | Scenario | Required outcome |
|---|---|---|
| F01 | Destination unavailable before send | No unconfirmed source commit; recover or fail closed |
| F02 | Destination delivery ambiguous | No speculative commit; duplicate allowed after recovery |
| F03 | Kill process after destination ACK, before source commit | Restart from durable checkpoint; no missing eligible IDs; duplicates accounted |
| F04 | Commit response lost after broker accepts or rejects | Read durable checkpoint before resuming; no silent reset |
| F05 | Rebalance with in-flight delivery | Revoked lane stops admission; stale completion cannot authorize new commit; broker checkpoint oracle |
| F06 | Competing members under load, 1→2→1 | No missing eligible IDs, correct partition mapping and confirmed prefix, duplicates reported |
| F07 | Expired retained offset or out-of-range checkpoint | Fail closed, operator diagnosis, no reset |
| F08 | Target partition mismatch, cluster alias, advertised endpoint violation | Reject before data movement |
| F09 | Oversize record and saturated native/application queues | No silent discard/commit; bounded resources with documented oversize allowance; poll remains healthy |
| F10 | Slow/failing flow alongside healthy flow | Isolation and fair progress within shared budget |
| F11 | SIGTERM during delivery/commit | Stop admission, drain only confirmed work within deadline or exit without speculative commit |
| F12 | Wrong CA, hostname, credentials, missing secret, denied ACL | Connection/operation fails closed; no downgrade or secret/payload disclosure |
| F13 | Sustained reference load and outage/recovery | Report latency/throughput/RSS/duplicates/recovery; 24h soak and 1M eligible IDs fault run required before target claim |
| F14 | Native arm64 and deployment rollout/rollback | Actual replication and safe group ownership under supported orchestration |

## Evidence levels
Model tests prove local algorithm properties. Broker integration tests prove only tested protocol scenarios. Product CLI/daemon tests prove actual composition. Deployment tests prove tested orchestration only. All are needed; do not substitute spike evidence for product fault recovery. Existing nine workflows remain regression gates; add focused fault workflows as implemented. No public release gate from H0.
