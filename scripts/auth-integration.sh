#!/usr/bin/env bash
set -euo pipefail
umask 077
work=$(mktemp -d)
prefix=mirrorjam-auth-${GITHUB_RUN_ID:-$$}
password=$(openssl rand -hex 24)
wrong_password=$(openssl rand -hex 24)
rotated_password=$(openssl rand -hex 24)
storepass=$(openssl rand -hex 24)
cleanup() {
  status=$?
  for name in source target; do
    if docker inspect "$prefix-$name" >/dev/null 2>&1; then
      if (( status != 0 )); then
        docker logs --tail=80 "$prefix-$name" 2>&1 | sed -e "s/$password/[REDACTED]/g" -e "s/$wrong_password/[REDACTED]/g" -e "s/$rotated_password/[REDACTED]/g" -e "s/$storepass/[REDACTED]/g" >&2 || true
      fi
      docker rm -f "$prefix-$name" >/dev/null 2>&1 || true
    fi
  done
  rm -rf "$work"
}
trap cleanup EXIT
openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj /CN=MirrorJam-test-CA -keyout "$work/ca.key" -out "$work/ca.pem" 2>/dev/null
openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj /CN=Wrong-test-CA -keyout "$work/wrong-ca.key" -out "$work/wrong-ca.pem" 2>/dev/null
printf 'extendedKeyUsage=clientAuth\n' >"$work/client-ext"
for identity in client wrong-client; do
  ca=ca
  if [[ "$identity" == wrong-client ]]; then ca=wrong-ca; fi
  openssl req -newkey rsa:2048 -nodes -subj /CN=mirrorjam-client -keyout "$work/$identity.key" -out "$work/$identity.csr" 2>/dev/null
  openssl x509 -req -in "$work/$identity.csr" -CA "$work/$ca.pem" -CAkey "$work/$ca.key" -CAcreateserial -days 1 -extfile "$work/client-ext" -out "$work/$identity.pem" 2>/dev/null
done
for name in source target; do
  port=39094
  id=MkU3OEVBNTcwNTJENDM2Qk
  protocol=SSL
  if [[ "$name" == target ]]; then port=49094; id=NDU3OEVBNTcwNTJENDM2Qk; protocol=SASL_SSL; fi
  mkdir "$work/$name"
  openssl req -newkey rsa:2048 -nodes -subj /CN=127.0.0.1 -keyout "$work/$name.key" -out "$work/$name.csr" 2>/dev/null
  printf 'subjectAltName=IP:127.0.0.1\nextendedKeyUsage=serverAuth\n' >"$work/server-ext"
  openssl x509 -req -in "$work/$name.csr" -CA "$work/ca.pem" -CAkey "$work/ca.key" -CAcreateserial -days 1 -extfile "$work/server-ext" -out "$work/$name.pem" 2>/dev/null
  openssl pkcs12 -export -inkey "$work/$name.key" -in "$work/$name.pem" -certfile "$work/ca.pem" -name kafka -passout "pass:$storepass" -out "$work/$name/server.p12"
  cat >"$work/$name/server.properties" <<EOF
process.roles=broker,controller
node.id=1
controller.quorum.voters=1@127.0.0.1:9093
controller.listener.names=CONTROLLER
listeners=INTERNAL://127.0.0.1:9092,CONTROLLER://127.0.0.1:9093,SECURE://0.0.0.0:9094
advertised.listeners=INTERNAL://127.0.0.1:9092,SECURE://127.0.0.1:$port
listener.security.protocol.map=INTERNAL:PLAINTEXT,CONTROLLER:PLAINTEXT,SECURE:$protocol
inter.broker.listener.name=INTERNAL
listener.name.secure.ssl.keystore.type=PKCS12
listener.name.secure.ssl.keystore.location=/fixture/server.p12
listener.name.secure.ssl.keystore.password=$storepass
listener.name.secure.ssl.key.password=$storepass
log.dirs=/tmp/mirrorjam-auth
offsets.topic.replication.factor=1
offsets.topic.num.partitions=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
group.initial.rebalance.delay.ms=0
auto.create.topics.enable=false
authorizer.class.name=org.apache.kafka.metadata.authorizer.StandardAuthorizer
super.users=User:ANONYMOUS
allow.everyone.if.no.acl.found=false
EOF
  if [[ "$name" == source ]]; then
    keytool -importcert -noprompt -alias test-ca -file "$work/ca.pem" -keystore "$work/source/trust.p12" -storetype PKCS12 -storepass "$storepass" >/dev/null 2>&1
    cat >>"$work/source/server.properties" <<EOF
listener.name.secure.ssl.client.auth=required
listener.name.secure.ssl.truststore.type=PKCS12
listener.name.secure.ssl.truststore.location=/fixture/trust.p12
listener.name.secure.ssl.truststore.password=$storepass
EOF
  else
    cat >>"$work/target/server.properties" <<EOF
listener.name.secure.ssl.client.auth=none
sasl.enabled.mechanisms=SCRAM-SHA-256,SCRAM-SHA-512,PLAIN
listener.name.secure.scram-sha-256.sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required;
listener.name.secure.scram-sha-512.sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required;
listener.name.secure.plain.sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required user_mirrorjam="$password";
EOF
  fi
  extra_ports=()
  if [[ "$name" == target ]]; then extra_ports=(-p 127.0.0.1:49095:9094); fi
  docker run -d "${extra_ports[@]}" --name "$prefix-$name" --user "$(id -u):$(id -g)" -e HOME=/tmp -e KAFKA_LOG4J_OPTS=-Dlog4j2.configurationFile=/opt/kafka/config/log4j2.yaml -e LOG_DIR=/tmp -p "127.0.0.1:$port:9094" -v "$work/$name:/fixture:ro" --entrypoint /bin/bash apache/kafka:4.0.2 -c "/opt/kafka/bin/kafka-storage.sh format -t $id -c /fixture/server.properties && exec /opt/kafka/bin/kafka-server-start.sh /fixture/server.properties" >/dev/null
  timeout 120 bash -c 'until docker exec "$1" /opt/kafka/bin/kafka-topics.sh --bootstrap-server 127.0.0.1:9092 --list; do sleep 2; done' _ "$prefix-$name"
done
kafka() {
  local name=$1 tool=$2
  shift 2
  docker exec "$prefix-$name" "/opt/kafka/bin/kafka-$tool.sh" --bootstrap-server 127.0.0.1:9092 "$@"
}
kafka source topics --create --topic auth.input --partitions 1 --replication-factor 1
kafka source acls --add --allow-principal User:CN=mirrorjam-client --operation Read --topic auth.input
kafka source acls --add --allow-principal User:CN=mirrorjam-client --operation Read --group auth-replication- --resource-pattern-type prefixed
for topic in auth.output.0 auth.output.1 auth.output.2 auth.output.rotation auth.output.egress auth.output.subscribed auth.output.worker auth.denied; do
  kafka target topics --create --topic "$topic" --partitions 1 --replication-factor 1
done
for mechanism in SCRAM-SHA-256 SCRAM-SHA-512; do
  kafka target configs --alter --add-config "$mechanism=[iterations=8192,password=$password]" --entity-type users --entity-name mirrorjam >"$work/scram-provision.log" 2>&1 || {
    sed -e "s/$password/[REDACTED]/g" -e "s/$storepass/[REDACTED]/g" "$work/scram-provision.log" >&2
    exit 1
  }
done
kafka target acls --add --allow-principal User:mirrorjam --operation Write --operation Read --topic auth.output. --resource-pattern-type prefixed
kafka target acls --add --allow-principal User:mirrorjam --operation IdempotentWrite --cluster
kafka target acls --add --allow-principal User:mirrorjam --operation Read --group auth-verifier
printf 'auth-fixture\n' | docker exec -i "$prefix-source" /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server 127.0.0.1:9092 --topic auth.input --producer-property acks=all
for name in source target; do
  timeout 90 bash -c 'until docker exec "$1" /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:9092 --describe --group auth-readiness >/dev/null 2>&1; do sleep 2; done' _ "$prefix-$name"
done
export MIRRORJAM_AUTH_CA="$work/ca.pem"
export MIRRORJAM_AUTH_CERT="$work/client.pem"
export MIRRORJAM_AUTH_KEY="$work/client.key"
export MIRRORJAM_AUTH_WRONG_CERT="$work/wrong-client.pem"
export MIRRORJAM_AUTH_WRONG_KEY="$work/wrong-client.key"
export MIRRORJAM_AUTH_USER=mirrorjam
export MIRRORJAM_AUTH_PASSWORD="$password"
export MIRRORJAM_AUTH_WRONG_PASSWORD="$wrong_password"
unset MIRRORJAM_AUTH_UNSET_PASSWORD
# Capture before displaying. Never print raw output containing a credential.
result=0
timeout 360 cargo test --locked -p mirrorjam-kafka --test auth_replication -- --ignored --nocapture mixed_authentication_replication >"$work/client.log" 2>&1 || result=$?
if grep -Fq -e "$password" -e "$wrong_password" -e "$storepass" "$work/client.log"; then
  echo "Credential canary found in client output" >&2
  exit 1
fi
cat "$work/client.log"
test "$result" -eq 0
for index in 0 1 2; do
  kafka source consumer-groups --describe --group "auth-replication-$index" | awk '$2 == "auth.input" && $3 == 0 && $4 == 1 { found=1 } END { exit !found }'
  kafka target get-offsets --topic "auth.output.$index" --time -1 | grep -Fx "auth.output.$index:0:1"
done
kafka target get-offsets --topic auth.denied --time -1 | grep -Fx 'auth.denied:0:0'
echo 'AUTH_INTEGRATION_VERIFIED: three mechanisms, broker checkpoints and denied topic'

# Subscribed secure group: explicit starting offset before any member joins.
kafka source consumer-groups --group auth-replication-subscribed --topic auth.input:0 --reset-offsets --to-offset 0 --execute
result=0
timeout 180 cargo test --locked -p mirrorjam-kafka --test auth_replication -- --ignored --exact authenticated_subscribed_group >"$work/subscribed.log" 2>&1 || result=$?
if grep -Fq -e "$password" -e "$wrong_password" -e "$storepass" "$work/subscribed.log"; then
  echo 'Credential canary found in subscribed output' >&2
  exit 1
fi
cat "$work/subscribed.log"
test "$result" -eq 0
kafka source consumer-groups --describe --group auth-replication-subscribed | awk '$2 == "auth.input" && $3 == 0 && $4 == 1 { found=1 } END { exit !found }'
kafka target get-offsets --topic auth.output.subscribed --time -1 | grep -Fx 'auth.output.subscribed:0:1'
echo 'SECURE_GROUP_VERIFIED: authenticated subscription, payload and durable checkpoint'

# Isolate the worker fixture from the rotation and native egress scenarios.
# Each session must process a fresh record, not just observe an old checkpoint.
kafka source topics --create --topic auth.worker.input --partitions 1 --replication-factor 1
kafka source acls --add --allow-principal User:CN=mirrorjam-client --operation Read --topic auth.worker.input
printf 'worker-first\n' | docker exec -i "$prefix-source" /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server 127.0.0.1:9092 --topic auth.worker.input --producer-property acks=all
kafka source consumer-groups --group auth-replication-worker --topic auth.worker.input:0 --reset-offsets --to-offset 0 --execute
cargo build --locked -p mirrorjam-cli
cat >"$work/worker.yaml" <<EOF
apiVersion: mirrorjam.io/v1alpha2
clusters:
  - name: source
    bootstrapServers: ["127.0.0.1:39094"]
    allowedEndpoints: ["127.0.0.1:39094"]
    dnsPins: [{endpoint: "127.0.0.1:39094", addresses: ["127.0.0.1:39094"]}]
    expectedClusterId: MkU3OEVBNTcwNTJENDM2Qk
    security:
      protocol: mtls
      caFile: "$work/ca.pem"
      certificateFile: "$work/client.pem"
      keyFile: "$work/client.key"
  - name: target
    bootstrapServers: ["127.0.0.1:49094"]
    allowedEndpoints: ["127.0.0.1:49094"]
    dnsPins: [{endpoint: "127.0.0.1:49094", addresses: ["127.0.0.1:49094"]}]
    expectedClusterId: NDU3OEVBNTcwNTJENDM2Qk
    security:
      protocol: sasl-plain-tls
      caFile: "$work/ca.pem"
      usernameEnv: MIRRORJAM_AUTH_USER
      passwordEnv: MIRRORJAM_AUTH_PASSWORD
flows:
  - name: worker
    source: {cluster: source, topic: auth.worker.input}
    target: {cluster: target, topic: auth.output.worker}
    consumerGroup: auth-replication-worker
    offsetReset: earliest
EOF
# The broker container defaults to a Log4j configuration that writes Java
# diagnostic output to stdout. Send diagnostics to stderr for the independent
# payload oracle; do not filter stdout or weaken the byte-for-byte comparison.
cat >"$work/target/console-log4j2.xml" <<'LOG4J'
<Configuration status="WARN">
  <Appenders>
    <Console name="stderr" target="SYSTEM_ERR">
      <PatternLayout pattern="%d %-5p %m%n"/>
    </Console>
  </Appenders>
  <Loggers>
    <Root level="WARN"><AppenderRef ref="stderr"/></Root>
  </Loggers>
</Configuration>
LOG4J
# The fixture uses disposable loopback brokers. This acknowledgement is not
# evidence of production network-policy enforcement.
for session in first resumed; do
  expected=1
  if [[ "$session" == resumed ]]; then
    expected=2
    printf 'worker-resumed\n' | docker exec -i "$prefix-source" /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server 127.0.0.1:9092 --topic auth.worker.input --producer-property acks=all
  fi
  result=0
  python3 scripts/supervise-group.py --config "$work/worker.yaml" --ack-external-egress >"$work/worker.log" 2>&1 &
  worker_pid=$!
  # Stop and reap the supervisor even when the independent broker oracle fails.
  timeout 90 bash -c 'until docker exec "$1" /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:9092 --describe --group auth-replication-worker 2>/dev/null | awk -v expected="$3" '\''$2 == "auth.worker.input" && $3 == 0 && $4 == expected { found=1 } END { exit !found }'\''; do kill -0 "$2" || exit 1; sleep 1; done' _ "$prefix-source" "$worker_pid" "$expected" || result=$?
  kill -TERM "$worker_pid" 2>/dev/null || true
  status=0
  wait "$worker_pid" || status=$?
  if grep -Fq -e "$password" -e "$wrong_password" -e "$storepass" "$work/worker.log"; then
    echo 'Credential canary found in worker output' >&2
    exit 1
  fi
  cat "$work/worker.log"
  test "$result" -eq 0
  test "$status" -eq 0
  grep -Fx 'event=secure_runtime_stopped' "$work/worker.log"
  kafka target get-offsets --topic auth.output.worker --time -1 | grep -Fx "auth.output.worker:0:$expected"
  # Independent target payload oracle; exact end offset above excludes duplicates.
  timeout 40 docker exec -e KAFKA_LOG4J_OPTS=-Dlog4j2.configurationFile=/fixture/console-log4j2.xml "$prefix-target" /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server 127.0.0.1:9092 --topic auth.output.worker --partition 0 --offset earliest --max-messages "$expected" --timeout-ms 15000 >"$work/worker-payload.txt"
  printf 'worker-first\n' >"$work/worker-expected.txt"
  if [[ "$session" == resumed ]]; then printf 'worker-resumed\n' >>"$work/worker-expected.txt"; fi
  diff -u "$work/worker-expected.txt" "$work/worker-payload.txt"
done
echo 'SECURE_WORKER_VERIFIED: supervised shutdown, restart, exact payloads and checkpoints without duplicate delivery'

# Rotation scenario: fresh clients only, no overlapping ownership.
printf '%s' mirrorjam >"$work/rotation-user"
printf '%s' "$password" >"$work/rotation-password"
export MIRRORJAM_AUTH_ROTATION_USER_FILE="$work/rotation-user"
export MIRRORJAM_AUTH_ROTATION_PASSWORD_FILE="$work/rotation-password"
rotation_test() {
  export MIRRORJAM_AUTH_ROTATION_PHASE="$1"
  local result=0
  timeout 120 cargo test --locked -p mirrorjam-kafka --test auth_replication -- --ignored --nocapture mounted_credentials_resume_after_rotation >"$work/rotation.log" 2>&1 || result=$?
  if grep -Fq -e "$password" -e "$wrong_password" -e "$rotated_password" -e "$storepass" "$work/rotation.log"; then
    echo 'Credential canary found in rotation output' >&2
    exit 1
  fi
  cat "$work/rotation.log"
  test "$result" -eq 0
}
rotation_test initial
kafka target configs --alter --add-config "SCRAM-SHA-512=[iterations=8192,password=$rotated_password]" --entity-type users --entity-name mirrorjam >"$work/rotation-provision.log" 2>&1 || {
  sed -e "s/$password/[REDACTED]/g" -e "s/$rotated_password/[REDACTED]/g" -e "s/$storepass/[REDACTED]/g" "$work/rotation-provision.log" >&2
  exit 1
}
rotation_test stale
kafka source consumer-groups --describe --group auth-replication-rotation | awk '$2 == "auth.input" && $3 == 0 && $4 == 1 { found=1 } END { exit !found }'
printf '%s' "$rotated_password" >"$work/rotation-next"
mv "$work/rotation-next" "$work/rotation-password"
printf 'auth-renewed\n' | docker exec -i "$prefix-source" /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server 127.0.0.1:9092 --topic auth.input --producer-property acks=all
rotation_test renewed
kafka source consumer-groups --describe --group auth-replication-rotation | awk '$2 == "auth.input" && $3 == 0 && $4 == 2 { found=1 } END { exit !found }'
kafka target get-offsets --topic auth.output.rotation --time -1 | grep -Fx 'auth.output.rotation:0:2'
echo 'ROTATION_VERIFIED: fresh credentials and resumed checkpoint'

result=0
timeout 90 cargo test --locked -p mirrorjam-kafka --test auth_replication -- --ignored --nocapture advertised_endpoint_rejected >"$work/endpoint.log" 2>&1 || result=$?
if grep -Fq -e "$password" -e "$wrong_password" -e "$rotated_password" -e "$storepass" "$work/endpoint.log"; then
  echo 'Credential canary found in endpoint output' >&2
  exit 1
fi
cat "$work/endpoint.log"
test "$result" -eq 0

bash scripts/native-egress-fixture.sh
kafka target get-offsets --topic auth.output.egress --time -1 | grep -Fx 'auth.output.egress:0:4'
