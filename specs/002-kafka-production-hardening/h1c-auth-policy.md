# H1c.1 — authenticated client policy and credential resolution

## Specify
Extend the verified TLS adapter with typed mTLS file references and SASL mechanisms SCRAM-SHA-256, SCRAM-SHA-512 and PLAIN, exclusively over TLS. Resolve SASL environment references at native client construction; reject missing, empty, oversized, NUL-containing credentials and invalid or equal reference names. No arbitrary native configuration or plaintext fallback. Retain TLS certificate, hostname and initial cluster identity verification and the existing single-partition experimental contracts. No remote CLI.

## Plan
Keep the config crate independent of broker dependencies. Introduce SecureClient and Authentication in the Kafka adapter; retain existing TLS wrappers. Use fixed port errors, no Debug for authentication policy, suppress native logs on authenticated clients. Unit test native property construction using an injected credential lookup, without mutating the process environment. No new dependencies. Native library copies and environment storage are not zeroized; log suppression is not a proven end-to-end redaction guarantee.

## Tasks / verification
- [x] Add typed client authentication and bounded credential validation.
- [x] Reuse authenticated source/sink construction and TLS verification.
- [x] Add configuration mapping and invalid credential unit tests.
- [ ] Verify pinned formatting, locked compile/test and all ten regressions.
- [ ] H1c.2: actual mixed mTLS/SASL two-broker tests including missing/wrong credentials, certificates, ACLs, native log canary scanning and independent broker checkpoint oracle.
- [ ] H1c.3: v1alpha2 composition, mounted secret file policy/permissions, rotation and advertised endpoint/egress trust boundary.

This is a partial H1c increment only. mTLS key/certificate paths are passed to the native library; readability, contents, permissions and certificate matching are not validated in this slice. No new broker authentication scenario has been executed. Do not enable remote runtime or claim R08/F12 acceptance until subsequent evidence. No publication.
