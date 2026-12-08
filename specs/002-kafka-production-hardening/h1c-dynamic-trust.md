# H1c.3c — dynamic trust bundle

## Specify
1. DNS trust: resolve explicitly admitted endpoints against an administrator-pinned set of socket addresses; reject empty or changed resolution snapshots.
2. Dynamic metadata: revalidate cluster identity and every advertised broker on the same native client at explicit operation boundaries.
3. Reconnect validation: exercise fresh resolution and metadata checks; fail closed on changes and do not silently resume an invalid session.
4. Egress enforcement: prove denial independently of application errors, including established connections in the disposable Linux namespace.

5. Session validation: retain a sticky failed state after a rejected revalidation; create a fresh guarded session only after explicit operator action.
6. Security fault tests: verify changed resolver answers, wrong cluster identity, denied advertised addresses and an established native session under external egress denial.

## Plan and limits
A DNS snapshot and metadata check are admission/detection, not socket-level enforcement. Native librdkafka can resolve and reconnect asynchronously between checks. Use independent deny-by-default external egress policy; no production network security claim based on snapshots. No remote CLI enablement. Avoid per-message synchronous metadata requests; expose an explicit guarded verification boundary first. Existing startup-only adapters remain experimental and cannot be used as a remote production gate.

## Acceptance
Deterministic resolver tests for changed, mixed, empty and failed answers, IPv4/IPv6; actual authenticated metadata checks, negative endpoint controls, and independent live egress fixture. Record which checks observe a live client versus a newly constructed one. Deployment-specific enforcement remains required. Exact-head preflight and eleven PR workflows. No new dependencies planned.
