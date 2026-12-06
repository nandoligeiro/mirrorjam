# Roadmap
All increments require specify → plan → tasks → implement → verify and human review. Bootstrap PR is administrative, not completion of Assess.

| Increment | Outcome | Gate |
|---|---|---|
| 0 | Discovery/Assess, proposed ADRs, spikes | Evidence and go/no-go |
| 1 | Walking skeleton: workspace, CLI, config, two clusters, CI, OCI, Helm | Reproducible installation and smoke |
| 2 | Reliable data plane | Fidelity, commit/rebalance/crash invariants |
| 3 | Operability | Bounded queues, retry, metrics, outage/soak, runbooks |
| 4 | Security/deployment | TLS/SASL, external secrets, hardening, supply chain |
| 5 | Performance/preview | Measured baseline and accepted targets |
| 6 | Cloud certification | Per-platform tested compatibility |
| 7 | GA candidate | Upgrade/rollback, external pilots, product/security gates |

P1: regex allowlist, OAuth, quotas, authenticated pause, explicit error policies, opt-in DLQ. P2: offset translation, failover checkpoints, selected metadata, optional operator/UI and advanced topology after evidence.

## Kafka-first evolution decision

Finish the Kafka walking skeleton and hardening before multi-broker implementation. IBM MQ and RabbitMQ are priority future sources, with other brokers assessed individually. See [multi-broker vision](architecture/multi-broker-vision.md). Distribution of the experimental Kafka artifact does not imply production readiness.

## Walking Skeleton closure proposal

See [verification ledger](../specs/001-walking-skeleton/verification.md) for evidence and explicit carry-forward of doctor. The [Kafka Production Hardening assessment](discovery/production-hardening.md) is the proposed next gate, not authorization for broad implementation or release.

## v0.2.0 reliability gate

[H0 detailed assessment](../specs/002-kafka-production-hardening/spec.md) proposes staged H1–H7 evidence-based acceptance. The next bounded implementation is H1a secure connection policy; no remote data movement until secure broker and topology evidence is available. Kafka-first remains the product direction.
