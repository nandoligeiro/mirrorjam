#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
cluster=mirrorjam-smoke
context=kind-$cluster
# Never use a caller's ambient Kubernetes context.
kubectl --context "$context" get nodes
test "$(kubectl --context "$context" get nodes -o name | wc -l)" -eq 1
helm lint charts/mirrorjam --strict
helm template local charts/mirrorjam >/tmp/mirrorjam-helm-rendered.yaml
if helm template invalid charts/mirrorjam --set mode=replicate >/dev/null 2>&1; then
  echo "Host networking must require explicit acknowledgement" >&2
  exit 1
fi
if helm template invalid charts/mirrorjam --set experimentalLocal.maxRecords=0 >/dev/null 2>&1; then
  echo "Invalid record limit unexpectedly accepted" >&2
  exit 1
fi
if helm template invalid charts/mirrorjam --set mode=standby --set experimentalLocal.acknowledgeHostNetwork=true >/dev/null 2>&1; then
  echo "Standby must reject host network acknowledgement" >&2
  exit 1
fi
if helm template invalid charts/mirrorjam --set image.digest=sha256:bad >/dev/null 2>&1; then
  echo "Invalid digest unexpectedly accepted" >&2
  exit 1
fi
digest="sha256:$(printf '%064d' 0)"
helm template pinned charts/mirrorjam --set mode=standby --set-string image.digest="$digest" | grep -F "mirrorjam@$digest"
helm --kube-context "$context" install standby charts/mirrorjam --set mode=standby --wait --timeout 5m
standby_state() {
  kubectl --context "$context" get deployment standby-mirrorjam -o json | python3 -c '
import json, sys
spec = json.load(sys.stdin)["spec"]
pod = spec["template"]["spec"]
assert spec["replicas"] == 0
assert spec["strategy"]["type"] == "Recreate"
assert pod.get("hostNetwork", False) is False
assert not pod["automountServiceAccountToken"]
assert pod["securityContext"]["runAsNonRoot"]
assert pod["containers"][0]["args"] == ["--help"]
assert pod["containers"][0]["securityContext"]["readOnlyRootFilesystem"]
assert pod["containers"][0]["resources"]["limits"]["memory"] == sys.argv[1]
' "$1"
  kubectl --context "$context" get networkpolicy standby-mirrorjam-standby -o json | python3 -c '
import json, sys
spec = json.load(sys.stdin)["spec"]
assert set(spec["policyTypes"]) == {"Ingress", "Egress"}
assert not spec.get("ingress")
assert not spec.get("egress")
'
  test -z "$(kubectl --context "$context" get pods,jobs,configmaps -l app.kubernetes.io/instance=standby -o name)"
}
standby_state 512Mi
helm --kube-context "$context" upgrade standby charts/mirrorjam --set mode=standby --set resources.limits.memory=768Mi --wait --timeout 5m
standby_state 768Mi
helm --kube-context "$context" rollback standby 1 --wait --timeout 5m
standby_state 512Mi
helm --kube-context "$context" uninstall standby --wait
helm --kube-context "$context" install validate charts/mirrorjam --wait --wait-for-jobs --timeout 5m
kubectl --context "$context" logs job/validate-mirrorjam
kubectl --context "$context" apply -f tests/kind/brokers.yaml
for broker in source target; do
  port=19092
  topic=mirrorjam.cli.input
  if [[ "$broker" == target ]]; then port=29092; topic=mirrorjam.cli.output; fi
  kubectl --context "$context" wait --for=condition=Ready pod/"$broker" --timeout=180s
  timeout 120 bash -c 'until kubectl --context "$1" exec "$2" -- /opt/kafka/bin/kafka-topics.sh --bootstrap-server 127.0.0.1:"$3" --list; do sleep 2; done' _ "$context" "$broker" "$port"
  kubectl --context "$context" exec "$broker" -- /opt/kafka/bin/kafka-topics.sh --bootstrap-server "127.0.0.1:$port" --create --topic "$topic" --partitions 1 --replication-factor 1
  timeout 90 bash -c 'until kubectl --context "$1" exec "$2" -- /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:"$3" --describe --group mirrorjam-readiness; do sleep 2; done' _ "$context" "$broker" "$port"
done
printf 'first\nsecond\n' | kubectl --context "$context" exec -i source -- /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server 127.0.0.1:19092 --topic mirrorjam.cli.input --producer-property acks=all
for attempt in 1 2; do
  helm --kube-context "$context" install "replicate-$attempt" charts/mirrorjam --set mode=replicate --set experimentalLocal.acknowledgeHostNetwork=true --wait --wait-for-jobs --timeout 5m
  kubectl --context "$context" logs job/"replicate-$attempt-mirrorjam"
done
actual=$(timeout 40 kubectl --context "$context" exec target -- /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server 127.0.0.1:29092 --topic mirrorjam.cli.output --from-beginning --max-messages 2 --timeout-ms 20000)
test "$actual" = "$(printf 'first\nsecond')"
kubectl --context "$context" exec source -- /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server 127.0.0.1:19092 --describe --group mirrorjam-cli-local | awk '$2 == "mirrorjam.cli.input" && $3 == 0 && $4 == 2 { found=1 } END { exit !found }'
for release in replicate-2 replicate-1 validate; do
  helm --kube-context "$context" uninstall "$release" --wait
done
