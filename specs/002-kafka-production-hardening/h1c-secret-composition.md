# H1c.3a — YAML composition and mounted secrets

PR24 main: eleven workflows passed. Add exclusive SASL environment or absolute mounted-file credential pairs to v1alpha2. Legacy environment pair remains supported; offline parser performs no I/O. Kafka adapter composes a validated cluster policy into a borrowed secure client with an owned bootstrap list. No remote CLI or continuous runtime. Mounted credentials are read at native client construction, bounded at 4096 bytes, valid UTF-8, nonempty, no NUL. Unix regular files only, no group write/execute or other access, no owner execute; group read is permitted for mounted Kubernetes secrets. Exact contents are preserved, including newline if present. Non-Unix file resolution fails closed. Trusted administrator-controlled paths only; symlinks supported for mounted secrets, not a hostile concurrent path swap sandbox. Existing native clients do not rotate automatically. Fresh clients reread files. Environment and native memory copies are not zeroized. No external dependencies added; internal config dependency and lock entry updated.

## Acceptance
- [x] Typed exclusive references, offline composition and bounded file reads.
- [x] Unit tests for file changes, permissions and size.
- [ ] Verify CI formatting, lint, tests and all eleven workflows.
- [ ] H1c.3b: endpoint metadata/egress enforcement, real mounted credential integration and rotation/reconnection evidence before remote runtime. Metadata checks alone do not prevent native connections to untrusted advertised endpoints. Separate ACL principals and complete secret redaction remain open.
