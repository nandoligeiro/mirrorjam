# Helm and Kubernetes slice

## Specify
Package the finite experimental Kafka CLI as a Kubernetes Job. Offline validation by default, explicit isolated-node replication mode, no production deployment or artifact publication. Lint, schema, template, local Kind installation, completion and broker evidence. No automatic retries or replica scaling.

## Plan
Use nonroot UID/GID 10001, read-only root, drop capabilities, RuntimeDefault seccomp, no mounted API token, resource requests/limits, bounded Job lifetime. Default pod network; opt-in hostNetwork only for the disposable single-node Kind fixture because the CLI requires loopback brokers. No shared node use, no claim of network isolation for hostNetwork. Do not change Rust or loosen its restrictions. Secret integration, network policies, deployment upgrades and long-running health probes are future production hardening work.

## Tasks
- [x] Add Helm chart, values schema and experimental documentation.
- [x] Add local Kind test and CI workflow.
- [ ] Verify lint, negative schema, installation, replication, restart and all regression workflows.
- [ ] Maintainer review and merge.
