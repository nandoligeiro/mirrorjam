# Product end-to-end replication — first evidence

## Specify
Exercise the actual engine and Kafka adapters against two independent disposable KRaft clusters. Verify binary payload, empty payload and tombstone, binary key, duplicate ordered nullable headers, partition and timestamp, durable source checkpoint and target high watermark. Stop after one successful commit and instantiate a new session from the independently observed checkpoint. No claim of crash recovery, distributed fencing or production support.

## Plan
Reuse the assessed Compose fixture. A dedicated integration test is ignored by default and explicitly invoked by a mandatory CI workflow. No new dependencies or lockfile changes. Keep runtime YAML/CLI wiring separate until real adapter integration is green; no unsafe public run command. Manual assignment requires exclusive ownership and a verified start position.

## Tasks / verify
- [x] Add real broker integration test using product crates.
- [x] Add isolated CI workflow with provisioning and cleanup.
- [ ] Confirm preflight gates and real broker test.
- [ ] Add failure injection and configuration/runtime wiring in follow-up before declaring E2E complete.

No claims of performance, authentication, automatic recovery or readiness for deployment.
