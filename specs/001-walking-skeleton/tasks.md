# Tasks — conditional on maintainer approval of architecture gate
- [ ] Maintainer merges architecture decision gate; confirm main green.
- [ ] Pin toolchain, select compatible dependencies, create root workspace and commit actual generated Cargo.lock. Run fmt, clippy, tests with --locked where supported.
- [ ] Evaluate maintained YAML parser and implement strict versioned config; validate unknown fields, flow topology and secret redaction.
- [ ] Add CLI validate/doctor/run/version; explicit experimental status.
- [ ] Add minimal safe smoke path using engine-owned ports and Kafka adapter; no commit before target ACK.
- [ ] Add two-cluster Compose and deterministic smoke test.
- [ ] Add minimal health/readiness/metrics, nonroot local OCI build and Helm chart.
- [ ] Verify kind installation, CI and acceptance; report limits. No public release without approval.
- [ ] Carry forward deferred gates from docs/discovery/architecture-decision-gate.md; do not mark them complete on skeleton merge.
