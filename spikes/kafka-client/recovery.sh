#!/usr/bin/env bash
set -euo pipefail
binary=target/debug/recovery
log=$(mktemp)
pid=
cleanup() {
  if [[ -n "$pid" ]]; then kill -KILL "$pid" 2>/dev/null || true; wait "$pid" 2>/dev/null || true; fi
  cat "$log"
  rm -f "$log"
}
trap cleanup EXIT
kafka_cli() {
  docker run --rm --network host apache/kafka:4.0.2 "$@"
}
for port in 19092 29092; do
  topic=recovery.input
  [[ "$port" != 29092 ]] || topic=recovery.output
  timeout 120 bash -c 'until docker run --rm --network host apache/kafka:4.0.2 /opt/kafka/bin/kafka-topics.sh --bootstrap-server 127.0.0.1:"$1" --list; do sleep 2; done' _ "$port"
  kafka_cli /opt/kafka/bin/kafka-topics.sh --bootstrap-server "127.0.0.1:$port" --create --topic "$topic" --partitions 1 --replication-factor 1
  timeout 90 bash -c 'until docker run --rm --network host apache/kafka:4.0.2 /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:"$1" --describe --group recovery-readiness; do sleep 2; done' _ "$port"
done
timeout 120 "$binary" seed
docker compose stop target
timeout 120 "$binary" outage
docker compose start target
timeout 120 bash -c 'until docker run --rm --network host apache/kafka:4.0.2 /opt/kafka/bin/kafka-topics.sh --bootstrap-server 127.0.0.1:29092 --list; do sleep 2; done'
"$binary" crash >"$log" 2>&1 &
pid=$!
for ((i=0; i<120; i++)); do
  if grep -qx ACK_BEFORE_COMMIT "$log"; then break; fi
  if ! kill -0 "$pid" 2>/dev/null; then echo "worker exited before crash barrier"; exit 1; fi
  sleep 1
done
grep -qx ACK_BEFORE_COMMIT "$log"
kill -KILL "$pid"
set +e
wait "$pid"
status=$?
set -e
pid=
test "$status" -eq 137
timeout 180 "$binary" resume
timeout 120 "$binary" verify
