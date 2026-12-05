# Experimental observability slice

## Specify
Expose process-local confirmed source, delivery and checkpoint counters separately; count typed failures without recording payload, keys, topics or credentials. Liveness means management HTTP responds; readiness means runtime initialization completed and session has not halted or completed, not continuous broker availability. Prometheus text exposition with fixed names and no dynamic labels. Optional loopback HTTP management listener with GET /healthz, /readyz, /metrics. No remote exposure or mutation.

## Plan
Separate observability crate; observe engine Step/EngineError at runtime boundary without changing engine dependencies. Axum 0.8.4 and Tokio on a dedicated management thread, optional CLI port, fixed key-value lifecycle logs and final summary. No tracing exporter yet; no lag or delivery latency metrics until directly measurable. HTTP shutdown cancels server; not a broker drain. No production readiness claim.

## Tasks
- [x] Implement telemetry and management adapter.
- [x] Integrate CLI runtime, test metric semantics and HTTP.
- [x] Generate actual lockfile and normalize formatting through draft CI (run 47563989226).
- [x] Remove temporary diagnostics.
- [ ] Verify all gates and obtain maintainer review.
