#!/usr/bin/env bash
set -euo pipefail
umask 077
work=$(mktemp -d)
prefix=mirrorjam-tls-${GITHUB_RUN_ID:-$$}
storepass=$(openssl rand -hex 24)
cleanup() {
  status=$?
  for name in source target; do
    if docker inspect "$prefix-$name" >/dev/null 2>&1; then
      if (( status != 0 )); then
        docker logs --tail=80 "$prefix-$name" 2>&1 | sed "s/$storepass/[REDACTED]/g" >&2 || true
      fi
      docker rm -f "$prefix-$name" >/dev/null 2>&1 || true
    fi
  done
  rm -rf "$work"
}
trap cleanup EXIT
openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj /CN=MirrorJam-test-CA -keyout "$work/ca.key" -out "$work/ca.pem" 2>/dev/null
openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj /CN=Wrong-test-CA -keyout "$work/wrong.key" -out "$work/wrong.pem" 2>/dev/null
for name in source target; do
  port=39094
  id=MkU3OEVBNTcwNTJENDM2Qk
  topic=tls.input
  if [[ "$name" == target ]]; then port=49094; id=NDU3OEVBNTcwNTJENDM2Qk; topic=tls.output; fi
  mkdir "$work/$name"
  openssl req -newkey rsa:2048 -nodes -subj /CN=127.0.0.1 -keyout "$work/$name.key" -out "$work/$name.csr" 2>/dev/null
  printf 'subjectAltName=IP:127.0.0.1\nextendedKeyUsage=serverAuth\n' >"$work/extensions"
  openssl x509 -req -in "$work/$name.csr" -CA "$work/ca.pem" -CAkey "$work/ca.key" -CAcreateserial -days 1 -extfile "$work/extensions" -out "$work/$name.pem" 2>/dev/null
  openssl pkcs12 -export -inkey "$work/$name.key" -in "$work/$name.pem" -certfile "$work/ca.pem" -name kafka -passout "pass:$storepass" -out "$work/$name/server.p12"
  cat >"$work/$name/server.properties" <<EOF
process.roles=broker,controller
node.id=1
controller.quorum.voters=1@127.0.0.1:9093
controller.listener.names=CONTROLLER
listeners=INTERNAL://127.0.0.1:9092,CONTROLLER://127.0.0.1:9093,SECURE://0.0.0.0:9094
advertised.listeners=INTERNAL://127.0.0.1:9092,SECURE://127.0.0.1:$port
listener.security.protocol.map=INTERNAL:PLAINTEXT,CONTROLLER:PLAINTEXT,SECURE:SSL
inter.broker.listener.name=INTERNAL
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
  docker run -d --name "$prefix-$name" --user "$(id -u):$(id -g)" -e HOME=/tmp -e KAFKA_LOG4J_OPTS=-Dlog4j2.configurationFile=/opt/kafka/config/log4j2.yaml -e LOG_DIR=/tmp -p "127.0.0.1:$port:9094" -v "$work/$name:/fixture:ro" --entrypoint /bin/bash apache/kafka:4.0.2 -c "/opt/kafka/bin/kafka-storage.sh format -t $id -c /fixture/server.properties && exec /opt/kafka/bin/kafka-server-start.sh /fixture/server.properties" >/dev/null
  timeout 120 bash -c 'until docker exec "$1" /opt/kafka/bin/kafka-topics.sh --bootstrap-server 127.0.0.1:9092 --list; do sleep 2; done' _ "$prefix-$name"
  docker exec "$prefix-$name" /opt/kafka/bin/kafka-topics.sh --bootstrap-server 127.0.0.1:9092 --create --topic "$topic" --partitions 1 --replication-factor 1
  timeout 90 bash -c 'until docker exec "$1" /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:9092 --describe --group tls-readiness; do sleep 2; done' _ "$prefix-$name"
done
export MIRRORJAM_TEST_CA="$work/ca.pem"
export MIRRORJAM_TEST_WRONG_CA="$work/wrong.pem"
timeout 240 cargo test --locked -p mirrorjam-kafka --test tls_replication -- --ignored
