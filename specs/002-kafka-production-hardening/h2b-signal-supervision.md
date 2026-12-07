# H2b — process signal supervision

## Specify
Local-only continuous mode gains an explicit POSIX supervisor. SIGTERM/SIGINT request cooperative stop through the existing stdin control channel. No new Rust dependencies or unsafe code. The supervisor owns the worker subprocess, forwards one stop request, waits up to 20 seconds, kills and reaps on deadline, and propagates failure. Forced termination is never reported as a graceful stop. The worker retains exclusive ownership of native clients. Existing direct CLI stdin mode remains unchanged.

## Plan
Use Python standard library for the experimental Linux supervisor, installed only as a repository script, not as a production image entrypoint. Register signal handlers before spawning, record cancellation via a flag, and poll the worker from the main thread. Do not perform blocking I/O in signal handlers. No shell invocation. Refuse unsupported arguments; only explicit local continuous command. On shutdown deadline exit nonzero; durable checkpoint determines restart position. Test both signals with actual brokers and a synthetic stuck worker for deadline escalation.

## Boundaries
This is process-level experimental supervision, not native Rust signal handling or Kubernetes readiness certification. Dynamic endpoint trust, in-flight fault evidence, production distribution and F01–F04/F07/F11 remain open. Remote runtime remains disabled. Exact-head preflight and all eleven PR gates required.
