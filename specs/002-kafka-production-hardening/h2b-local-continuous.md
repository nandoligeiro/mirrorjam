# H2b — local continuous runtime, first slice

## Specify
Continuous single-owner experimental loopback replication, explicit opt-in, no new remote access. Stop requests prevent starting another engine step; an already-started delivery/checkpoint step finishes or fails under existing adapter semantics. Fail closed on any engine error; resume only by a fresh process reading durable checkpoint. Keep finite run unchanged.

## Plan
Use a dedicated stdin control thread and bounded stop channel (one event, disconnect also stops). The worker owns its native clients and checks cancellation between steps. EOF or a line on stdin requests stop. This is an explicit experimental control mechanism, not OS signal handling. Require an open control stream for unattended experiments; no production daemon or Kubernetes Deployment support. Use existing lifecycle transitions and telemetry; mark readiness false before dropping resources. Do not detach an active replication worker on timeout.

## Acceptance
Real two-broker fixture: launch continuous command with controlled stdin, wait for readiness, replicate records, request stop, verify exit and broker checkpoint, restart, verify new records only. External timeout bounds test, not native shutdown guarantee. Existing finite tests unchanged. Exact-head preflight and all PR gates.

## Remaining
SIGTERM/SIGINT integration, process-level bounded shutdown, stop during in-flight native calls, F01–F04/F07/F11 fault evidence, and dynamic endpoint trust remain mandatory. H2b is partial; no production or remote runtime claim. No new dependencies in this first slice.
