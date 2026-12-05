# Experimental runtime composition

## Specify
Explicitly acknowledged finite local run: mirrorjam run --config FILE --experimental-local --max-records N (1..1000). One flow, two plaintext loopback bootstrap endpoints, exactly one partition per topic; no external credentials or remote deployment. Exclusive group ownership is an operator prerequisite, not enforced by this slice. Never silently reset an expired committed offset. Resolve a missing checkpoint according to the declared earliest/latest policy. Success only after requested count of confirmed commits. Fail closed on errors. No daemon mode.

## Plan
CLI reads bounded configuration, obtains a restricted projection from validated config, resolves source metadata/watermarks/checkpoint, composes existing adapters and engine. Reuse existing dependencies; only local dependency edges change. Add a real CLI workflow scenario. Explicit loopback bootstrap restriction is not a guarantee of loopback advertised broker addresses or distinct cluster identities. Deadline checked between steps, not a hard timeout on blocking native calls. SIGTERM draining, real group fencing, remote TLS/SASL, native memory limits, automatic retry and crash injection remain pending.

## Tasks
- [x] Restricted runtime config projection and CLI wiring.
- [x] Checkpoint discovery and partition metadata validation.
- [x] CLI broker integration scenario and negative tests.
- [ ] Remote formatting, locked compile, tests and all regressions.
- [ ] Maintainer review and merge.
