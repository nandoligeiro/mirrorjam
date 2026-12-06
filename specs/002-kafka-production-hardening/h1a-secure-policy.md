# H1a — typed secure connection policy

## Specify
Preserve v1alpha1 offline validation and the restricted plaintext loopback experiment. Add v1alpha2 as a separate secure policy version: each cluster declares an expected cluster identity, distinct across configured clusters, and a typed encrypted protocol. TLS, mTLS, SCRAM-SHA-256, SCRAM-SHA-512 and PLAIN-over-TLS are configuration variants only. No plaintext policy in v1alpha2; no arbitrary native options or TLS verification-disable switches. Credentials are external references (environment variable names for SASL, certificate/key file paths for mTLS); no secret resolution or network I/O. Reject missing references, equal username/password reference, missing or duplicate expected identity and unknown fields. Maintain static error messages; do not expose parsed credentials in Debug. New variants/identity fields are rejected in v1alpha1.

## Plan
Reuse strict serde parser; expose a borrowed validated secure connection projection for future composition. It does not represent authenticated or connected clients. Expected IDs are declarations, not proof of cluster identity; H1b must compare actual broker identity, validate endpoint trust and enforce native TLS settings. File contents, permissions, secret rotation and actual authentication are H1b/H1c work. PLAIN is accepted only as an explicit TLS policy, not enabled in any client. Legacy offline config still accepts remote plaintext descriptions, but the existing runtime continues to reject them. No runtime changes or new dependencies.

## Tasks
- [x] Add secure version and typed variants.
- [x] Add independent cluster policy projection and secure example.
- [x] Add negative and compatibility tests.
- [ ] Confirm rustfmt, locked compilation/tests and all nine regressions.
- [ ] Review and merge; no remote run until H1b/H1c evidence.

No production security claim. H1a does not resolve credentials, verify cluster identity at runtime, validate advertised broker endpoints, perform TLS handshake or authorize public release.
