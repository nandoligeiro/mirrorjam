# H2a — read-only doctor and lifecycle foundations

## Specify
Provide local-only read-only diagnostics for the existing experimental single-partition topology. Check source topic, retained range and existing group checkpoint without assigning/subscribing, consuming or committing; check target metadata without producing. Do not print endpoints, credentials, topic/group names or offsets. Fail closed for remote configurations. Doctor does not establish target write authorization or exclusive ownership.

## Plan
Reuse the existing read-only resolve_start query and add a metadata-only consumer for the target (no group membership, auto-create disabled). CLI doctor --config FILE uses the same local topology restriction as run. Keep remote diagnostics disabled until H1c.3c dynamic trust and deployment evidence. Add a broker-independent lifecycle model with explicit terminal states and cooperative cancellation between bounded poll steps. No continuous runtime or signal handling in this slice.

## Acceptance
- CLI help and invalid arguments/config tests; no network for rejected remote policy.
- Real local broker test: doctor before replication and after existing checkpoint; independent offsets unchanged and no target records created by doctor.
- Lifecycle model tests: start, stop request, drain completion, failure and terminal rejection.
- Native supervised poll cancellation experiment on empty assigned partition; thread owns client, cancellation observed between 250ms polls, bounded completion measured with timeout. This is not a bound on synchronous commits, delivery, client creation or destructor in production.
- Exact-head remote preflight and eleven PR checks before merge.

## Remaining
Production shutdown needs cancellation around native I/O and bounded process supervision; H2b remains gated on security prerequisites. No claim of live DNS/metadata trust, active reconnect or production readiness.
