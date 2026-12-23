# H9 — Release material verification and controlled distribution

## Entry evidence
H8 PR #39 passed eleven pull-request workflows at `569eddaad64692cd122309b08d2416be8bb3234b`. The measured two-broker smoke replicated 2,000 × 1,024-byte records at 31.85 records/s, with p95 step 12,390 µs and sampled process peak RSS 16,948 KiB. These measurements are not a production SLA. Main push evidence must pass before a follow-up PR.

## Increments
1. Pin both multi-platform base inputs using the identical digests observed in successful native AMD64 and ARM64 OCI jobs. Verify the full Dockerfile, Cargo.lock and toolchain hashes and the literal FROM materials against the exact checkout in staging preflight. Reject missing or substituted pins. Test offline; do not write to a registry.
2. Review the per-platform vulnerability report and update affected dependencies or base images when a verified fix exists. No waived critical, high or unknown findings.
3. Rehearse promotion to a disposable local registry; verify pulled image identity and platform index by digest, and test rollback. No GHCR write without separate maintainer authorization.
4. Verify signature and build provenance bound to immutable digests, then validate the chart's digest-based deployment and consumer verification instructions.
5. Measure sustained workload, outage and restart with independent payload/checkpoint oracles and documented resource limits.

## Stop conditions
No registry publication, production-readiness claim, or release authorization follows from unsigned local evidence, tag pinning, or the H8 smoke. Package repositories used at build time may still change; digest pinning alone does not make the build byte-reproducible. Preserve the existing release security gates.

## H8 main OCI vulnerability evidence
The two local-image-evidence artifacts from OCI workflow run 51402489897 at
`772be4bda7124e4e7dc7426ee0c25061839eaa01` were downloaded and their archive SHA-256
digests matched the GitHub artifact metadata. Each architecture has 11 high,
14 medium, 6 low and 11 negligible matches; no critical or unknown matches.
The five unique high CVEs are:
- CVE-2026-95619 and CVE-2026-102010 (GCC runtime packages).
- CVE-2026-146837 and CVE-2026-146838 (libc6).
- CVE-2026-120664 (libssl3t64).

The scanner records `wont-fix` and no fixed versions for these specific installed
packages. That is not an absence-of-risk determination. No finding is waived;
release preflight remains blocked by any high or unknown match. Reassess after
base/dependency updates and fresh scans.

## Rehearsal scope
The OCI workflow stages the exact tested images from the same run and checkout.
PR artifacts have a separate rehearsal-only name, never the release artifact
name. The disposable registry uses loopback without credentials or package-write
permission. The script validates manifest/config/layer identities, blob presence,
platform-specific index pulls, and rollback of a temporary index pointer. The
rollback uses the same two images (different descriptor order); it is not an
application-version rollback. The registry fixture tag is not a product
material. A successful rehearsal cannot override the high/unknown release gate.
