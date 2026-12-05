# Increment delivery pipeline
Each PR targeting main and each push to main triggers Increment CI; manual runs are also supported. The initial quality gate checks baseline documents and, once a root Cargo workspace exists, requires pinned toolchain configuration, lockfile, formatting, Clippy and tests. Configure the stable check name "Increment quality gate" as required in repository rulesets after verifying its first run; this PR does not configure rulesets.
## Progressive gates
- Assess: evidence review, documentation baseline, isolated spike tests.
- Walking skeleton: Rust checks, two-cluster smoke, local OCI build, Helm lint/template and kind installation.
- Reliable data plane: integration, property and deterministic crash/rebalance tests.
- Operability: outage/soak and chaos workflows, manual or scheduled.
- Security/deployment: dependency and image scanning, secret-redaction tests, Helm security checks.
- Preview: multiarch build/smoke, SBOM, provenance, signatures and explicit maintainer-approved SemVer release.
- GA: compatibility, upgrade/rollback and pilot evidence.
Keep PR jobs read-only with no publication credentials; separate release workflow and protected environments. Pin external actions by full commit SHA and review updates. Do not publish on every merge. A merged increment is not a release.
The bootstrap workflow does not yet validate Markdown syntax, execute Kafka tests, build images or publish artifacts. Runner execution and branch rules must be verified separately.
