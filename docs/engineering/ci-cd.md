# Increment delivery pipeline
PRs to main and pushes to main trigger six workflows (Increment CI, Assessment spikes, Kafka client spike, Reliability recovery spike, Rebalance spike, Security and native build spike). The security workflow has three jobs, giving eight checks in total. Baseline post-PR8 all passed. No publication credentials in PR jobs.

## Next CI design
Before expensive integration jobs, centralize formatting, Clippy and unit validation in an explicit prerequisite job within a single orchestrating workflow or reusable job graph. Do not remove existing required checks until replacement coverage is verified and rulesets updated by maintainer. Retain stable check names or explicitly migrate branch requirements. Avoid duplicate build work with verified cache keys and artifacts; never skip tests based on cache hit. No pipeline restructuring in the gate PR itself.
Run cargo fmt locally, then fmt --check, clippy and tests before opening PRs. Use pinned toolchain and actual committed lockfile, not regenerated lockfiles, for the root workspace. Existing isolated Kafka spike still generates a lockfile: unresolved reproducibility issue.
Branch protection/ruleset configuration not verified; maintainer should require successful checks and prevent direct main changes. No public publication on merge.

## Progressive gates
- Assess: evidence and explicit maintainer decision, isolated spikes.
- Walking Skeleton: root Rust checks, two-cluster smoke, local OCI build, Helm lint/template/kind.
- Reliable data plane: integration/property/fault tests and real rebalance fencing.
- Operability: native RSS/backpressure/outage/soak and runbooks.
- Security/deployment: dependency/image scans, redaction, external secrets, Helm security.
- Preview: multiarch runtime smoke, SBOM, provenance, signatures, benchmarks and explicit release approval.
- GA: compatibility, upgrade/rollback, external pilots.
Pin third-party actions to reviewed full SHAs. Separate release workflow with protected environment. A merged increment is not a release.
