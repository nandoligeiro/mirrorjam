# H1c.2 — authenticated two-broker integration

## Specify / plan
Exercise existing product adapters against independent disposable Kafka 4.0.2 clusters, source requiring mTLS and target requiring SASL_SSL with SCRAM-SHA-256, SCRAM-SHA-512 or PLAIN. Provision ephemeral certificates and passwords, explicit topic/group ACLs, and three fresh target topics. Run negative controls for missing/untrusted client certificate, wrong/missing SASL password and unauthorized topic. Verify positive replication after negative controls, source checkpoint from broker admin tooling and target high watermarks. Capture client output before printing and reject exact synthetic credential canaries. Keep all ten existing workflows and add Product authentication integration.

## Boundaries
Fixture internal plaintext listeners and anonymous superuser are isolated inside disposable containers; never use this pattern in production. The target test principal has read access for verification and write access for replication, not a complete least-privilege production role separation. Denied topic control checks metadata access; independent high watermark confirms no records on denied topic, not every authorization failure path. Source and target use a shared ephemeral CA for this test. Exact canary scan of captured client output is not proof against transformed secrets, process memory exposure or every log source. Broker failure diagnostics are redacted for generated passwords. No rotation, v1alpha2 composition, advertised endpoint enforcement, remote CLI, fencing or continuous runtime. No dependency changes.

## Tasks
- [x] Add mixed-authentication integration test and fixture.
- [x] Add separate CI workflow and checkpoint/watermark oracle.
- [ ] Verify pinned formatting, compilation and all eleven workflows.
- [ ] Maintainer review and merge; confirm green main.
- [ ] Carry remaining security gates to H1c.3 and subsequent assessment.
