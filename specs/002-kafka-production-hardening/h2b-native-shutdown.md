# H2b — native shutdown, supervision and recovery bundle

## Specify
Three cohesive increments: native POSIX SIGTERM/SIGINT capture, shutdown deadline supervision, and controlled fault/restart verification. Keep the single-owner Rust engine, confirmed-delivery checkpoint invariant and local experimental restrictions. Preserve existing stdin mode for regression tests; introduce explicit --signals mode with no stdin dependency. No remote execution or multi-replica guarantee.

## Plan
Use Tokio signal support on Unix with a dedicated signal-control thread and current-thread runtime. Register both handlers before starting native clients; fail closed if registration fails. Forward the first signal through a bounded channel and start a 20-second process deadline. A completion channel disarms the deadline only after the replication engine has returned and dropped native resources. If deadline expires, exit 124 without claiming graceful stop; restart from durable checkpoint. No unsafe code. Non-Unix signal mode rejects explicitly. Retain Python supervisor as an experimental oracle, not a runtime dependency.

## Tasks
- [ ] Resolve pinned dependencies with Cargo-generated lockfile and exact-head preflight.
- [ ] Implement signal registration and deadline supervision with deterministic unit tests.
- [ ] Add CLI signal mode and real-broker SIGTERM/SIGINT controlled restart assertions.
- [ ] Add fault/recovery evidence for an interrupted in-flight operation with independent broker oracle.
- [ ] Verify all eleven workflows; do not claim F01–F04/F07/F11 complete absent evidence.

## Delivery
Group related increments in one PR with atomic commits and individual acceptance criteria. Never relax quality gates. No release publication. Dynamic endpoint trust remains a separate blocking security package.
