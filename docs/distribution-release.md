# Distribution and release contract

The current candidate remains experimental. No registry publication is authorized by a pull request or a successful smoke test.

## Artifact identities
- Image: ghcr.io/nandoligeiro/mirrorjam:<approved-version>
- Chart: oci://ghcr.io/nandoligeiro/charts/mirrorjam
- Release consumers must use a verified immutable image digest.
- Linux amd64 and arm64 native builds must both pass. Native replication evidence is currently amd64 only.

## Required release evidence
1. Approved immutable source commit and version, all required CI checks passing.
2. Locked Rust build, recorded toolchain and base image digests; no claim of reproducibility until independently verified.
3. Per-platform SBOM and vulnerability assessment, with documented disposition of findings.
4. Multi-platform OCI index and its digest; verify native artifact architecture and nonroot execution.
5. Signed provenance and signature bound to the published digest, with verification of repository/workflow identity and issuer.
6. Versioned chart package, recorded chart digest, verified image digest and installation/rollback evidence.
7. Explicit maintainer authorization before publishing; narrow registry write permission only in the release job, never in PR smoke jobs.

## Upgrade boundary
Standby chart upgrades and rollback verify Kubernetes manifest behavior only. Active data-plane upgrades require independent durable checkpoint and eligible-record oracles, mixed-version compatibility, duplicate accounting, stale-owner rejection and recovery tests. Standby does not satisfy these conditions. No release may claim production support until those gates and secure remote runtime gates are closed.

## Failure handling
Fail closed on missing evidence, unverifiable signature, mismatched digest, incompatible version or failed smoke test. Do not repoint an existing version tag. Quarantine suspect artifacts; document an approved remediation or rollback to a separately verified digest.

## Implementation status
Native OCI smoke, SPDX SBOM, critical vulnerability gate and local Helm package exist. H7 adds main-only staged image archives, checksum and identity verification, and a manual read-only release preflight. These additions require successful integrated CI and a successful main preflight before use. The PR does not authorize publication.

## Release stop conditions
- Do not grant registry write permissions until the exact tested image round trip and trusted main-run verification succeed.
- Review every high finding with a documented disposition; unclassified and critical findings block staging verification.
- Pin base image digests and record build materials before claiming build provenance.
- Publish only after explicit maintainer approval; verify the resulting per-platform manifests and OCI index against staged image identities. Sign the immutable index and verify signer identity and provenance before making a version available. Do not substitute a release-workflow signature for build provenance.
- The current chart remains standby only. Do not market it as production-ready replication.
