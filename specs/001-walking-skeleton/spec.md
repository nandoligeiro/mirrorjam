# Walking skeleton — draft
Prerequisite: Assess go/no-go. No production guarantees or certified cloud support.
Deliver Cargo workspace, CLI validate/doctor/run/version, versioned strict YAML, two independent Kafka clusters in Compose, a minimal end-to-end Kafka smoke path, CI, local OCI image and minimal Helm installation in kind. Any smoke-only data path must be explicitly experimental and must not commit before confirmed target delivery.

Acceptance: FR-01 strict parsing and semantic validation (scope documented); FR-11 CLI and basic health; DIST-01 local Helm smoke without Rust on consuming machine. Remaining FR/DIST gates tracked for later increments. Negative tests for invalid config and no secrets in output. No publication without approval.
