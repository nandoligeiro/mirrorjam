# Assessment — proposed, not approved
Source: maintainer PRD v0.2. No external research, compiled spike or benchmark completed in this bootstrap.

Alternatives: MM2 (mature Connect-based replication and offset translation), Cluster Linking (platform-native capabilities), managed replication (lower maintenance), custom consumer/producer (flexibility). Compare equivalent semantics, operational footprint, compatibility and total cost; do not claim superiority.

Required spikes: rdkafka TLS/SASL/native build on amd64 and arm64; consumer assignment/revocation and commit fencing; native buffer accounting and bounded memory; producer delivery ambiguity; YAML parser and schema; OCI runtime dependencies; Helm installation and CI runner costs.
Open questions: trademark/name, Apache-2.0 approval, reference load, minimum broker/client versions, timestamp policy, latency, cloud auth priority, offset translation, duplicate budget, strict ordering during failures, maintenance model.

Reference targets (unmeasured): zero missing eligible retained records in 1M-record fault test; p95 latency <=1s at 10k msg/s, 1KiB, 12 partitions, same region; >=10k msg/s per 2 vCPU/512MiB worker with TLS; RSS p99 <=400MiB during 24h soak; resume <=60s after destination health; availability objective 99.9% pending SLI definition; no untreated exploitable high/critical findings; first replication <=10min. Compare MM2 with equivalent settings, >=3 runs, 1/10/100KiB payloads, publish latency quantiles, bytes/s, CPU, RSS, duplicates and recovery. No commercial SLA.

Risk register: premature commit, duplicate replay, native memory, cloud incompatibility, external loops, retention, rebalance ordering, C/ OAuth maintenance and low adoption. Assign owners at kickoff. Gate: evidence and explicit maintainer go/no-go before broad implementation.
