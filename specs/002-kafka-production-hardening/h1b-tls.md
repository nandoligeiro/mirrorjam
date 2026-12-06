# H1b — experimental two-broker TLS integration

## Specify / plan
Add TLS-only adapter constructors with explicit CA, mandatory certificate and hostname verification and expected broker cluster identity checked on the same client used for I/O. Preserve existing plaintext experimental CLI without enabling remote CLI execution. Refactor source checkpoint resolution to reuse verified consumer. Test fresh single-partition Kafka 4.0.2 fixtures with ephemeral CA, independently issued server certificates, distinct cluster IDs, wrong CA, hostname and cluster identity negative controls, confirmed binary replication and durable checkpoint recovery. No dependency changes.

## Boundaries
TLS authenticates servers, not client principals in this slice. The adapter's borrowed TLS connection parameters are not yet wired to v1alpha2 configuration. Expected IDs are checked at initialization only; no continuous identity checks, advertised endpoint allowlist or network egress enforcement yet. Fixture-only internal plaintext listeners are isolated inside containers. Distinct source and target identities are a caller prerequisite until composition validates both. No ACL, mTLS, SASL or secret rotation evidence; no production remote run, group fencing, multiparty ownership or automatic recovery. H1b is partial F08/F12 evidence only. Follow-up required before remote runtime authorization.

## Tasks
- [x] TLS adapter and cluster identity checks.
- [x] Two-broker fixture, negative controls, product integration workflow.
- [ ] Confirm pinned rustfmt, locked tests and all ten workflows.
- [ ] Review and merge after green checks.
