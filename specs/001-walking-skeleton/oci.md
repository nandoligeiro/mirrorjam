# OCI distribution slice

## Specify
Build the existing finite experimental Kafka CLI in a multi-stage image. Native amd64 and arm64 builds and CLI execution in CI, nonroot numeric identity, read-only filesystem smoke, no capabilities, no registry publication. Test actual two-broker replication and restart in an amd64 container.

## Plan
Pinned Rust 1.85.1 Debian bookworm builder, matching Debian slim runtime, runtime CA and OpenSSL libraries, locked release build, allowlisted Docker build context. Base tags are not digest-pinned yet; SBOM, provenance, signing and vulnerability policy are release gates. Use Linux host networking only for disposable replication fixture because runtime intentionally restricts bootstrap endpoints to IPv4 loopback. Do not weaken that restriction or present host networking as a production deployment pattern. ARM64 proves native build and CLI execution, not broker replication.

## Tasks
- [x] Add Dockerfile and restricted context.
- [x] Add native image CI matrix and containerized replication smoke.
- [x] Record Kafka-first evolution direction.
- [ ] Verify image builds and smoke results on both architectures.
- [ ] Review and merge; no push to GHCR.

Helm must address safe experimental networking and finite job lifecycle; do not deploy this as an always-on production worker.
