# Experimental quickstart — Kafka-first

Use a disposable Linux development host with Docker Engine and Compose. For Kubernetes, also install Kind, kubectl and Helm. No local Rust installation is required (Docker builds the binary). The image is not published and first-run duration is not measured. No real credentials or production brokers.

## Docker
From the repository root:
```sh
docker build -t mirrorjam:smoke .
docker run --rm --network none --read-only --cap-drop ALL mirrorjam:smoke --version
docker compose -f spikes/kafka-client/compose.yaml up -d
bash scripts/oci-smoke.sh
docker compose -f spikes/kafka-client/compose.yaml down -v
```
Always run the cleanup command even after a failed test. Script requires fresh brokers, no existing fixture topics and exclusive consumer group ownership. It seeds two records and runs two sequential finite sessions against loopback brokers. Linux host networking is only for this local fixture.

## Kind / Helm
Use a new disposable single-node cluster named mirrorjam-smoke. Do not reuse a production cluster or an existing cluster with that name.
```sh
kind create cluster --name mirrorjam-smoke --wait 120s
kind load docker-image mirrorjam:smoke --name mirrorjam-smoke
bash scripts/kind-smoke.sh
kind delete cluster --name mirrorjam-smoke
```
Always delete the disposable cluster after failure too. The script selects the explicit Kind context, validates chart and negative cases, provisions two loopback brokers, runs offline validation and two finite replication Jobs, checks target output and source checkpoint, then uninstalls releases. Do not enable the hostNetwork replication option on shared nodes.

## Known limits and diagnosis
Current runtime: one flow, one partition each, two plaintext loopback bootstrap endpoints, 1–1000 records, external exclusive ownership. Bootstrap restriction is not an advertised-broker or cluster-identity guarantee. No automatic retry, fencing, hard native-call deadline, TLS/SASL wiring or daemon lifecycle. Duplicate delivery is possible across ambiguous checkpoint outcomes. Loopback HTTP health means the listener responds; readiness means initialized/not halted or completed, not continuous broker health. Process-local counters reset on restart. CLI doctor and reliable lag/latency metrics are not implemented. No in-place Job upgrades.
If smoke fails, inspect Docker Compose logs or `kubectl --context kind-mirrorjam-smoke get pods,jobs` and pod/job logs before cleanup. Do not skip failed gates or reset group offsets to mask a failure. See [verification ledger](../specs/001-walking-skeleton/verification.md).
