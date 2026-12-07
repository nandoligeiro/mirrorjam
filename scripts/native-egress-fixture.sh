#!/usr/bin/env bash
set -euo pipefail
umask 077
# Run only with the disposable auth fixture and synthetic mounted credentials.
ns="mj-native-${GITHUB_RUN_ID:-$$}"
work=$(mktemp -d)
host_pid=
cleanup() {
  sudo ip netns pids "$ns" 2>/dev/null | xargs -r sudo kill 2>/dev/null || true
  sudo ip netns del "$ns" 2>/dev/null || true
  if [[ -n "$host_pid" ]]; then kill "$host_pid" 2>/dev/null || true; fi
  rm -rf "$work"
}
sudo ip netns add "$ns"
trap cleanup EXIT
sudo ip netns exec "$ns" ip link set lo up
python3 scripts/native-egress-relay.py host "$work" &
host_pid=$!
for _ in $(seq 1 100); do
  [[ -f "$work/host.ready" ]] && break
  sleep 0.1
done
test -f "$work/host.ready"
sudo ip netns exec "$ns" sudo -u "$(id -un)" python3 scripts/native-egress-relay.py client "$work" &
for _ in $(seq 1 100); do
  [[ -f "$work/client.ready" ]] && break
  sleep 0.1
done
test -f "$work/client.ready"
# Resolve exactly the Cargo-built executable, never select a stale binary by glob.
cargo test --locked -p mirrorjam-kafka --test auth_replication --no-run --message-format=json >"$work/build.json"
binary=$(python3 - "$work/build.json" <<'PY'
import json
import sys
with open(sys.argv[1]) as stream:
    paths = [
        item["executable"]
        for line in stream
        if (item := json.loads(line)).get("reason") == "compiler-artifact"
        and item.get("target", {}).get("name") == "auth_replication"
        and item.get("executable")
    ]
assert len(paths) == 1
print(paths[0])
PY
)
test -x "$binary"
run_phase() {
  local phase=$1 result=0
  sudo ip netns exec "$ns" sudo -u "$(id -un)" env \
    MIRRORJAM_AUTH_CA="$MIRRORJAM_AUTH_CA" \
    MIRRORJAM_AUTH_ROTATION_USER_FILE="$MIRRORJAM_AUTH_ROTATION_USER_FILE" \
    MIRRORJAM_AUTH_ROTATION_PASSWORD_FILE="$MIRRORJAM_AUTH_ROTATION_PASSWORD_FILE" \
    MIRRORJAM_EGRESS_WORK="$work" \
    MIRRORJAM_EGRESS_PHASE="$phase" \
    timeout 100 "$binary" --ignored --exact native_egress_delivery >"$work/client.log" 2>&1 || result=$?
  if grep -Fq -f "$MIRRORJAM_AUTH_ROTATION_PASSWORD_FILE" "$work/client.log"; then
    echo 'Credential canary found in native egress output' >&2
    exit 1
  fi
  cat "$work/client.log"
  test "$result" -eq 0
}
run_phase allowed
test -s "$work/accepted-49094"
before=$(wc -l <"$work/accepted-49094")
deny_egress() {
sudo ip netns exec "$ns" nft -f - <<'NFT'
table inet mirrorjam_native_fixture {
  chain output {
    type filter hook output priority 0; policy drop;
    ip daddr 127.0.0.1 tcp dport 49094 counter drop
    ct state established,related accept
    ip daddr 127.0.0.1 tcp dport 49095 accept
    counter drop
  }
}
NFT
}
deny_egress
run_phase denied
test "$(wc -l <"$work/accepted-49094")" -eq "$before"
sudo ip netns exec "$ns" nft list chain inet mirrorjam_native_fixture output | grep -E 'tcp dport 49094 counter packets [1-9][0-9]* bytes [0-9]+ drop'
sudo ip netns exec "$ns" nft delete table inet mirrorjam_native_fixture
run_phase restored
test "$(wc -l <"$work/accepted-49094")" -gt "$before"
echo 'NATIVE_EGRESS_VERIFIED: native delivery, denied advertised port and fresh-client recovery'

# Block established native traffic, then recover using the same producer.
run_phase live &
live_pid=$!
wait_marker() {
  for _ in $(seq 1 300); do
    [[ -f "$work/$1" ]] && return 0
    kill -0 "$live_pid" 2>/dev/null || return 1
    sleep 0.1
  done
  return 1
}
wait_marker live.ready
deny_egress
touch "$work/live.deny"
wait_marker live.failed
sudo ip netns exec "$ns" nft list chain inet mirrorjam_native_fixture output | grep -E 'tcp dport 49094 counter packets [1-9][0-9]* bytes [0-9]+ drop'
sudo ip netns exec "$ns" nft delete table inet mirrorjam_native_fixture
touch "$work/live.restore"
wait "$live_pid"
echo 'LIVE_EGRESS_VERIFIED: established native delivery denied and same producer recovered'
