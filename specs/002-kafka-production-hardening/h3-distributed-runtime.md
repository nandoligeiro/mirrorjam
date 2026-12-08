# H3 — distributed replication bundle

## Specify and plan
1. Group ownership: experimental subscribed consumer, no manual assignment outside callback.
2. Epoch fencing: invalidate assignment tokens on revoke, reject stale completions before commit.
3. Multi-partition: one outstanding record per lane, monotonic confirmed positions, legitimate offset gaps.
4. Rebalance: invalidate old work on membership change, resolve durable positions and reject expired checkpoints.
5. Worker coordination: initially one synchronous poll owner, serialize commits, no unbounded dispatch.
6. Recovery evidence: actual two-cluster group 1→2→1, independently read committed offsets and eligible target records, test stale completion and broker generation rejection separately.

Use eager assignment for the initial fixture; do not assume a local epoch is broker-side fencing. Keep polling and bounded operation durations, no auto commit/store, no silent resets. A delivery accepted before revocation may duplicate; never claim exactly-once. Initial code stays isolated from the existing local CLI. No remote enablement until security and runtime gates pass.

## Tasks and acceptance
- [ ] Broker-independent assignment and one-in-flight lane state, deterministic tests for stale tokens, offset gaps, revocation and commit ambiguity.
- [ ] Native subscription and generation-aware commit fixture, prove actual stale commit rejection without relying solely on local checks.
- [ ] Multi-partition fidelity, worker coordination and recovery fixture, independent F05/F06 oracles.
- [ ] Exact-head preflight and all eleven existing PR workflows. Record gaps rather than declaring certification.

No new dependencies planned. H1c.3c PR #34 passed eleven PR and eleven main workflows; explicit DNS/metadata checks and live egress fixture are evidence, not production enforcement or automatic reconnect interception.
