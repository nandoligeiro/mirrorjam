#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
for port in 19092 29092; do
  topic=mirrorjam.cli.input
  if [[ "$port" == 29092 ]]; then topic=mirrorjam.cli.output; fi
  timeout 120 bash -c 'until docker run --rm --network host apache/kafka:4.0.2 /opt/kafka/bin/kafka-topics.sh --bootstrap-server 127.0.0.1:"$1" --list; do sleep 2; done' _ "$port"
  docker run --rm --network host apache/kafka:4.0.2 /opt/kafka/bin/kafka-topics.sh --bootstrap-server "127.0.0.1:$port" --create --topic "$topic" --partitions 1 --replication-factor 1
  timeout 90 bash -c 'until docker run --rm --network host apache/kafka:4.0.2 /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:"$1" --describe --group mirrorjam-readiness; do sleep 2; done' _ "$port"
done
printf 'first\nsecond\n' | docker run --rm -i --network host apache/kafka:4.0.2 /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server 127.0.0.1:19092 --topic mirrorjam.cli.input --producer-property acks=all
for attempt in 1 2; do
  timeout 150 docker run --rm --network host --read-only --cap-drop ALL --security-opt no-new-privileges -v "$PWD/examples/local-experimental.yaml:/config.yaml:ro" mirrorjam:smoke run --config /config.yaml --experimental-local --max-records 1
done
actual=$(timeout 40 docker run --rm --network host apache/kafka:4.0.2 /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server 127.0.0.1:29092 --topic mirrorjam.cli.output --from-beginning --max-messages 2 --timeout-ms 20000)
test "$actual" = "$(printf 'first\nsecond')"
