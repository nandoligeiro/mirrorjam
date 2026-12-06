# H1c.3c — declarative endpoint admission and isolated egress evidence

- Optional v1alpha2 allowedEndpoints accepts 1–256 explicit host:port entries, includes every bootstrap address, rejects duplicates and legacy version use. Composition transfers the policy into SecureClient. Existing configs without the field remain experimental.
- Real SASL_SSL fixture uses an alternate reachable bootstrap port; positive control authenticates without allowlist, restricted client must reject the broker-advertised port outside policy.
- Independent disposable Linux network namespace with nftables default-drop output, exact IPv4 TCP allow rule, positive controls before and after, server-side connection counts and firewall drop counter. No host firewall mutation. This proves basic network enforcement in the fixture, not Kafka-specific credential denial.
- Require exact-head remote preflight and all integration checks.

## Mandatory remaining boundary
The network fixture and real Kafka admission test are separate. They do NOT prove that librdkafka cannot connect to an untrusted advertised broker before credential transmission. No production firewall or CNI policy is installed by MirrorJam; no remote runtime is enabled. DNS changes, metadata updates and reconnect under enforced broker-specific egress require a combined live fixture and deployment-specific evidence. No claim of full F08 acceptance, automatic rotation or production certification. Next gate must combine actual native Kafka traffic with enforced egress and independent denied-connection evidence. Do not count this slice as completing H1c.3c until that gate is met.
