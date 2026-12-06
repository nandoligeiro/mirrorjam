# Tasks — experimental Walking Skeleton verification

- [x] Maintainer merges architecture decision gate; confirm main green (PR #9).
- [x] Foundation slice (PR #10): workspace, pinned toolchain, core and experimental CLI.
- [x] Strict versioned YAML and locked dependencies (PR #11).
- [x] Sequential engine ports and in-memory invariants (PR #12).
- [x] Experimental Kafka adapter and actual generated lock (PR #13).
- [x] Two-cluster product E2E and controlled restart (PR #14).
- [x] Restricted CLI runtime (PR #15): validate/run/version/help.
- [x] Basic loopback health/readiness/metrics (PR #16).
- [x] Local nonroot OCI image, native AMD64/ARM64 smoke (PR #17).
- [x] Helm chart and isolated Kind replication verification (PR #18).
- [x] Consolidate baseline evidence, requirements, quickstart and limitations (PR #19 proposal).
- [ ] Maintainer accepts explicit doctor carry-forward and PR #19 checks; confirm main green.
- [ ] Implement doctor (FR-11 partial; proposed carry-forward into hardening).
- [ ] Satisfy deferred production, performance, security, compatibility and release gates separately.

See [verification ledger](verification.md). Checked items are bounded experimental scope, not full PRD or production acceptance. No release/publication approval.
