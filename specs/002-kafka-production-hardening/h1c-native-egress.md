# H1c.3c — integrated native Kafka egress evidence

## Scope
Use the existing authenticated Kafka fixture after controlled SCRAM-SHA-512 rotation. A disposable Linux network namespace hosts two byte-transparent TCP relays (bootstrap 49095 and advertised broker 49094) to the existing TLS broker via a filesystem Unix socket. TLS and SASL terminate only on the real broker. No payload or credential logging. Native test process runs as the runner user, not root. Root is used only for namespace and nftables setup/cleanup.

## Acceptance
- With both ports reachable, actual SecureClient/KafkaSink delivers one synthetic record.
- Install namespace-only output default-drop policy, allow bootstrap, explicitly drop advertised port even for established connections. Use fresh client, with both endpoints in application allowlist to isolate the network gate.
- Require failed native delivery, nonzero advertised-port firewall drop counter, and no new accepted connections at advertised-port relay. Never infer denial merely from an application error.
- Remove fixture policy, create fresh client and require successful delivery and increased advertised-port connection count. Independent broker high watermark must be exactly two.
- Exact-head branch preflight, eleven PR checks and main verification.

## Boundaries
This is a static loopback/IP/port experiment with trusted relays and synthetic credentials, not a production network sandbox or an adversarial process isolation test. No production egress provisioning, DNS mutation, live broker metadata changes, source checkpoint/consumer egress fault oracle or active-client reconnect guarantee. Fresh-client recovery is not live reconnect. F08 remains partial until deployment-specific enforcement and dynamic metadata/DNS/reconnect evidence are available. Keep remote runtime disabled; H2 read-only lifecycle work may be assessed independently, but no remote replication until the outstanding security gate is met. No new Rust dependencies.
