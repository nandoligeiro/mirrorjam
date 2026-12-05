# Strict configuration slice
## Specify
Offline validation of one YAML document, API mirrorjam.io/v1alpha1, explicit named cluster list and flows, explicit protocol and reset policy, no embedded credential fields. Unknown and duplicate struct fields rejected; duplicate names, destinations, source group reuse, exact case-insensitive bootstrap duplicates and known topic cycles rejected. Bounded input 256 KiB, 64 clusters and 256 flows. Partition preservation and at-least-once are fixed invariants, not tunable switches.
## Plan
Serde derive and yaml_serde 0.10.7 (YAML Organization maintained fork, declared Rust 1.82 baseline; https://docs.rs/crate/yaml_serde/0.10.7). serde_yaml upstream unmaintained; newer serde-saphyr baseline may exceed pinned Rust. Evaluate compatibility and transitive dependencies in CI; no claim of security certification. Parser errors mapped to static categories to avoid exposing input. Cluster list rather than dynamic YAML map makes duplicate names explicit. Offline identity checks cannot detect DNS aliases or actual cluster IDs; doctor/runtime must verify. Plaintext is explicit for local test use, not a production recommendation. No actual secret lookup, TLS, Kafka connection, alias-expansion memory guarantee or schema publication. No runtime offset-reset implementation.
## Tasks / verify
- [x] Config crate and example.
- [x] Semantic validation and negative tests.
- [x] CLI validate with bounded reading.
- [x] Generate actual lockfile from Cargo and commit; remove temporary lockfile diagnostic (Increment CI run 47554934186).
- [ ] Confirm all locked quality gates and regressions; review and merge.
