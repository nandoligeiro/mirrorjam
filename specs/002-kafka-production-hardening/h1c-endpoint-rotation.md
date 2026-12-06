# H1c.3b — endpoint admission and controlled credential renewal

## Scope and acceptance
- Optional exact host/port allowlist on experimental SecureClient. Reject unlisted bootstrap addresses before credential resolution. Verify advertised broker metadata at startup after authenticated cluster ID check. Reject empty broker metadata and any unlisted endpoint. No automatic DNS trust or wildcard matching.
- Real mounted SCRAM-SHA-512 password renewal test using disposable source mTLS and target SASL_SSL. Replicate first record, drop clients, rotate broker credential, reject stale mounted password, check broker checkpoint unchanged, atomically replace file, seed second record, create fresh clients and resume from committed offset 1. Independently verify checkpoint 2 and target high watermark 2. Existing auth scenarios remain unchanged.
- Exact synthetic canary scan of rotation test output and redaction of provisioning errors.
- Require exact-head Increment CI push preflight before opening draft PR, all eleven PR workflows before ready, and main verification after merge.

## Security boundary
Metadata inspection is a startup admission check, NOT network enforcement. librdkafka can connect to advertised endpoints before and after this check; DNS resolution and later metadata updates are not constrained by this feature. Do not claim F08 acceptance or enable remote runtime. The optional library API is not yet a declarative YAML endpoint policy. Existing experimental clients without the allowlist retain their previous behavior. Credential renewal is controlled restart only, not live automatic rotation or a distributed fencing guarantee. Test covers one SCRAM mechanism, one partition, no competing owners. CA/client certificate rotation, distinct production ACL principals, and full secret redaction are not established.

## Egress design decision gate
Prefer independently enforced deny-by-default workload egress, allowing only explicitly provisioned broker IPs/ports and required DNS resolver traffic. For Kubernetes, assess CNI NetworkPolicy enforcement, stable IP/CIDR ownership, DNS changes, and namespace isolation; standard NetworkPolicy does not provide FQDN allowlists. For standalone deployments assess equivalent host/network controls. Do not silently depend on an unenforced manifest or broad CIDR. Require a negative fixture with a reachable but disallowed advertised endpoint and independent connection-attempt oracle demonstrating denial before credential transmission; verify permitted traffic, DNS/metadata change, reconnect, and failure behavior. This evidence is mandatory before remote runtime, and remains a follow-up gate.

## Tasks
- [x] Add startup endpoint policy and unit checks.
- [x] Add controlled mounted credential renewal fixture.
- [ ] Exact-head remote preflight and all integration checks.
- [ ] Declarative endpoint policy and real advertised-endpoint negative scenario.
- [ ] Enforced egress and independent connection oracle, including metadata/DNS changes.
- [ ] Review automatic renewal lifecycle with H2; no remote runtime until gates pass.
