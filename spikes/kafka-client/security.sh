#!/usr/bin/env bash
set -euo pipefail
umask 077
work=$(mktemp -d)
broker=mirrorjam-security-${GITHUB_RUN_ID:-$$}
cleanup() {
  status=$?
  if docker inspect "$broker" >/dev/null 2>&1; then
    docker logs --tail=100 "$broker" >"$work/broker.log" 2>&1 || true
    if [[ "$status" != 0 ]]; then
      docker inspect --format 'broker state={{.State.Status}} exit={{.State.ExitCode}}' "$broker" || true
      # Redact generated secrets before printing diagnostic logs.
      sed -e "s/$password/[REDACTED]/g" -e "s/$storepass/[REDACTED]/g" "$work/broker.log" >&2
    fi
    docker rm -f "$broker" >/dev/null 2>&1 || true
  fi
  rm -rf "$work"
}
# Ephemeral synthetic credentials; never enable shell tracing.
password=$(openssl rand -hex 24)
storepass=$(openssl rand -hex 24)
trap cleanup EXIT
openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj /CN=MirrorJam-test-CA -keyout "$work/ca.key" -out "$work/ca.pem" 2>/dev/null
openssl req -newkey rsa:2048 -nodes -subj /CN=localhost -keyout "$work/server.key" -out "$work/server.csr" 2>/dev/null
printf 'subjectAltName=DNS:localhost,IP:127.0.0.1\nextendedKeyUsage=serverAuth\n' >"$work/extensions"
openssl x509 -req -in "$work/server.csr" -CA "$work/ca.pem" -CAkey "$work/ca.key" -CAcreateserial -days 1 -extfile "$work/extensions" -out "$work/server.pem" 2>/dev/null
openssl pkcs12 -export -inkey "$work/server.key" -in "$work/server.pem" -certfile "$work/ca.pem" -name kafka -passout "pass:$storepass" -out "$work/server.p12"
openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj /CN=Untrusted-test-CA -keyout "$work/wrong.key" -out "$work/wrong.pem" 2>/dev/null
mkdir "$work/config"
cp "$work/server.p12" "$work/config/"
cat >"$work/config/server.properties" <<EOF
process.roles=broker,controller
node.id=1
controller.quorum.voters=1@127.0.0.1:9093
controller.listener.names=CONTROLLER
listeners=INTERNAL://127.0.0.1:9092,CONTROLLER://127.0.0.1:9093,SECURE://0.0.0.0:9094
advertised.listeners=INTERNAL://127.0.0.1:9092,SECURE://127.0.0.1:39094
listener.security.protocol.map=INTERNAL:PLAINTEXT,CONTROLLER:PLAINTEXT,SECURE:SASL_SSL
inter.broker.listener.name=INTERNAL
sasl.enabled.mechanisms=SCRAM-SHA-256
listener.name.secure.scram-sha-256.sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required;
listener.name.secure.ssl.keystore.type=PKCS12
listener.name.secure.ssl.keystore.location=/fixture/server.p12
listener.name.secure.ssl.keystore.password=$storepass
listener.name.secure.ssl.key.password=$storepass
listener.name.secure.ssl.client.auth=none
log.dirs=/tmp/mirrorjam-secure
offsets.topic.replication.factor=1
offsets.topic.num.partitions=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
group.initial.rebalance.delay.ms=0
auto.create.topics.enable=false
EOF
# Only the test broker receives its own private key/store. Run as the host UID.
docker run -d --name "$broker" --user "$(id -u):$(id -g)" -e HOME=/tmp -e KAFKA_LOG4J_OPTS=-Dlog4j2.configurationFile=/opt/kafka/config/log4j2.yaml -e LOG_DIR=/tmp -p 127.0.0.1:39094:9094 -v "$work/config:/fixture:ro" --entrypoint /bin/bash apache/kafka:4.0.2 -c '/opt/kafka/bin/kafka-storage.sh format -t MkU3OEVBNTcwNTJENDM2Qk -c /fixture/server.properties && exec /opt/kafka/bin/kafka-server-start.sh /fixture/server.properties' >/dev/null
echo "Waiting for internal Kafka listener"
deadline=$((SECONDS + 120))
until docker exec "$broker" /opt/kafka/bin/kafka-topics.sh --bootstrap-server 127.0.0.1:9092 --list >"$work/readiness.log" 2>&1; do
  if [[ "$(docker inspect --format '{{.State.Running}}' "$broker")" != true ]]; then
    echo "Kafka broker exited during initialization" >&2
    exit 1
  fi
  if (( SECONDS >= deadline )); then
    echo "Kafka internal listener readiness deadline exceeded" >&2
    cat "$work/readiness.log" >&2
    exit 1
  fi
  sleep 2
done
echo "Internal Kafka listener ready"
docker exec "$broker" /opt/kafka/bin/kafka-topics.sh --bootstrap-server 127.0.0.1:9092 --create --topic security.input --partitions 1 --replication-factor 1
echo "Provisioning SCRAM user"
docker exec "$broker" /opt/kafka/bin/kafka-configs.sh --bootstrap-server 127.0.0.1:9092 --alter --add-config "SCRAM-SHA-256=[iterations=8192,password=$password]" --entity-type users --entity-name mirrorjam-test >/dev/null
# Check coordinator readiness before testing the client.
timeout 90 bash -c 'until docker exec "$1" /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:9092 --describe --group security-readiness >/dev/null 2>&1; do sleep 2; done' _ "$broker"
export MIRRORJAM_TEST_PASSWORD="$password"
export MIRRORJAM_TEST_CA="$work/ca.pem"
export MIRRORJAM_TEST_WRONG_CA="$work/wrong.pem"
echo "Running TLS/SCRAM assertions"
timeout 180 target/debug/security
