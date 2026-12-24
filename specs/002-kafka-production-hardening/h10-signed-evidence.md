# H10a — Signed evidence rehearsal (non-release)

## Entry evidence

H9 PR #40 merged at `f7731f5b69a02e17002839aed1d11f0efda3b1a3`; all eleven push workflows passed. The OCI workflow [51482496673](https://github.com/nandoligeiro/mirrorjam/actions/runs/51482496673) successfully rehearsed exact native AMD64/ARM64 images, digest-pinned pulls and index pointer rollback. The verified local OCI index was `sha256:68a59a7dbfd872d9c4e215022b7020e140614b14d7d394806d220fecb8bb4cb8`.

The AMD64/ARM64 evidence and staged-image ZIPs were downloaded, and their SHA-256 hashes matched GitHub's artifact metadata. Both scans contain 11 high, 14 medium, 6 low and 11 negligible matches; zero critical/unknown. There are five distinct high CVEs across both platforms.

## Vulnerability disposition — no waivers

| CVE | Installed package(s) on both architectures | Installed version | Disposition |
|---|---|---|---|
| CVE-2026-95619, CVE-2026-102010 | gcc-14-base, libgcc-s1, libgomp1, libstdc++6 | 14.2.0-19 | Debian trixie vulnerable/no DSA; testing/unstable fixed, not a verified runtime replacement |
| CVE-2026-146837, CVE-2026-146838 | libc6 | 2.41-12+deb13u6 | Trixie vulnerable; no verified fix in current stable runtime |
| CVE-2026-120664 | libssl3t64 | 3.5.10-1~deb13u1 | Debian tracker records vulnerable/unfixed |

Scanner reports have empty fixed-version lists and `wont-fix` states for these installed packages. That is not a waiver. No base image change is made without a verified compatible candidate and fresh native scan. Do not mix testing/unstable libraries into the stable distroless base to suppress a scan. Release preflight still rejects every high, critical or unknown match.

Sources consulted for stable-package disposition:
- https://security-tracker.debian.org/tracker/source-package/gcc-14
- https://security-tracker.debian.org/tracker/source-package/glibc
- https://security-tracker.debian.org/tracker/CVE-2026-120664

## Predicate v1

Use the in-toto Statement v1 envelope for a **custom local rehearsal evidence predicate**, not SLSA build provenance. The subject is the exact SHA-256 of the OCI index bytes. The predicate binds source SHA and run ID, both platform manifest/config digests, staged archive, package inventory, SPDX SBOM and scan hashes, vulnerability counts and blocker IDs, and the original H9 rehearsal evidence. It explicitly sets `release_authorized: false`. Inputs are fixed paths, verified staging checksums, native config content hashes and validated index descriptors. Rebuilding the statement from the same inputs produces identical bytes.

## Acceptance

- Statement generation succeeds against the actual H9 artifacts and rejects changed manifests, scan bytes, critical findings and relabelled source/scope.
- OCI CI installs Cosign v3.1.5 using the checksum-verifying, SHA-pinned installer action. Rehearse a detached signature of the statement with a random per-job private key; verify with the public key, then reject tampered bytes and a wrong key. Do not request OIDC, credentials, registry writes or public transparency logging. Private keys stay outside artifacts and are removed on exit.
- Retain only the index/manifests, original rehearsal report, signed statement, detached signature, public key and explicit success marker. This proves cryptographic verification in a disposable CI job, **not trust in the maintainer's release identity**. The public key is ephemeral and not a production trust anchor; no Rekor entry or trusted timestamp exists. The flags excluding transparency verification apply only to this local test, never the production verifier.
- Keep H9 integrity, source checks, native workflows and vulnerability gates intact.

## Follow-ups

H10b: actual Cosign OCI image/index signature in a disposable registry; enforced release identity, trusted root and transparency/timestamp policy; build provenance independently verified against exact material and workflow identities. H10c: digest-only Helm deployment and consumer verification with rejection of substituted digests. Remediate blockers when stable fixes or verified compatible replacement bases exist. H11: sustained load, actual application-version rollback, availability and recovery evidence.

No GHCR writes, release publication or production-readiness claim from this increment.
