# H4/H5 — resilience and operational visibility

## Six increments
1. Backpressure: explicit admission before owned message copies; fail closed on oversize, never discard and advance a checkpoint.
2. Memory budget: checked accounting of key, value and header bytes; bounded native queues and documented protocol/allocator overhead. Measure RSS separately.
3. Retry policy: capped exponential delay with jitter, retry only operations proven not to have applied; ambiguous delivery or commit requires durable recovery. No automatic replay inside an uncertain session.
4. Flow isolation: independent failure state and budgets; healthy flow must progress when another flow fails. Prove this with disposable brokers.
5. Lag metrics: broker high watermark minus durable committed position, not record count or last stable offset. Missing, expired and failed observations are unavailable, never zero.
6. Telemetry: bounded-cardinality counters, confirmation latency and budget gauges; no record IDs, payloads or secrets.

## Acceptance
Unit tests for overflow, exact limits, rejection, retry caps and unavailable lag. Native oversize rejection before copy and no checkpoint advance. Actual two-flow fault isolation and independent broker offsets. Native queue settings are not a hard process memory bound. Synchronous poll owner remains experimental; pause/resume under continuous saturation and broker-level stale generation evidence require explicit tests.

Preserve all eleven workflows, exact-head preflight, and existing CLI behavior. No production remote enablement or release claim. PR #35 passed eleven PR and eleven main workflows; F05/F06 still lack an in-flight stale commit oracle.

## Fixture retention regression
PR #36 product E2E run 48486546145 observed target partition bounds (2, 3) rather than (0, 3). Broker logs confirm retention-driven segment deletion of synthetic records timestamped in November 2023 (604800000 ms default retention). Disposable E2E topics now explicitly retain records for the fixture lifetime, preserving deterministic timestamps and independent record/offset assertions. This is test-only, not a production retention recommendation. F07 expired-offset testing must use separately provisioned topics with explicit retention/deletion controls. The earlier per-partition verifier remains in place; the fix requires fresh CI evidence.
