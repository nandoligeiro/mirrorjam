# MirrorJam engineering guidelines

- Treat the approved PRD and accepted specifications as the source of truth; do not invent requirements.
- Keep the project cloud-agnostic; isolate provider-specific integrations.
- Prefer idiomatic safe Rust, explicit errors, bounded resource usage and clear ownership.
- Never log secrets or message payloads by default.
- Document delivery guarantees, ordering, offset handling and failure modes before implementing replication.
- Use small pull requests with acceptance criteria and tests. Record significant decisions as ADRs.
- Once the Cargo workspace exists, require cargo fmt --all -- --check, cargo clippy --workspace --all-targets -- -D warnings, and cargo test --workspace.
- Do not claim production readiness without integration, failure-recovery and performance evidence.
