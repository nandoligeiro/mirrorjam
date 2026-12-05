# MirrorJam

**Reliable Kafka replication, anywhere.**

Cloud-neutral Kafka-to-Kafka replication engine built in Rust, designed for explicit delivery semantics, bounded resources, security and operational visibility.

Early development: no production release, measured performance or certified cloud support. Proposed MVP: unidirectional partition-preserving at-least-once replication with possible duplicates, source group checkpoints and no mandatory external database. Cross-cluster exactly-once and automatic application failover are non-goals.

Distribution targets: one multiarch OCI image, separate OCI Helm chart and standalone binaries. No artifacts published yet.

## Experimental local container

On a Linux development host, start the disposable brokers and build the image:

```bash
docker compose -f spikes/kafka-client/compose.yaml up -d
docker build -t mirrorjam:smoke .
bash scripts/oci-smoke.sh
docker compose -f spikes/kafka-client/compose.yaml down -v
```

The smoke script requires fresh brokers/topics and exclusive ownership of the test group. It uses host networking only to reach the loopback test brokers. The image runs as UID/GID 10001 with read-only config. This finite experimental session is not a production deployment.

## Experimental Kubernetes package

See [Helm chart](charts/mirrorjam/README.md) for offline validation and the isolated Kind replication experiment. No production deployment or registry publication is implied.

## Experimental verification

See the [quickstart](docs/quickstart.md), [verification ledger](specs/001-walking-skeleton/verification.md) and [proposed production hardening assessment](docs/discovery/production-hardening.md). Walking Skeleton acceptance is conditional and does not certify production readiness. The CLI doctor command remains a documented gap.

## Product evolution

Kafka-first: finish distribution and reliability hardening before extracting multi-broker contracts. See [multi-broker vision](docs/architecture/multi-broker-vision.md) for planned IBM MQ, RabbitMQ and other adapters.

See [Ideation](docs/discovery/ideation.md), [Assessment](docs/discovery/assessment.md), [Roadmap](docs/roadmap.md), and [walking skeleton draft](specs/001-walking-skeleton/spec.md). Development follows specification-driven incremental PRs with human review.
