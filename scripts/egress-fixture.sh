#!/usr/bin/env bash
set -euo pipefail
# Disposable Linux network namespace only. No host firewall modifications.
ns="mj-egress-${GITHUB_RUN_ID:-$$}"
work=$(mktemp -d)
server_pid=
cleanup() {
  if [[ -n "$server_pid" ]]; then sudo kill "$server_pid" 2>/dev/null || true; fi
  sudo ip netns pids "$ns" 2>/dev/null | xargs -r sudo kill 2>/dev/null || true
  sudo ip netns del "$ns" 2>/dev/null || true
  rm -rf "$work"
}
sudo ip netns add "$ns"
trap cleanup EXIT
sudo ip netns exec "$ns" ip link set lo up
cat >"$work/oracle.py" <<'PY'
import selectors
import socket
import sys
from pathlib import Path

directory = Path(sys.argv[1])
selector = selectors.DefaultSelector()
for port in (39094, 49094):
    listener = socket.socket()
    listener.bind(("127.0.0.1", port))
    listener.listen()
    selector.register(listener, selectors.EVENT_READ, port)
(directory / "ready").touch()
while True:
    for key, _ in selector.select():
        connection, _ = key.fileobj.accept()
        with connection:
            with (directory / str(key.data)).open("a") as log:
                log.write("accepted\n")
            connection.sendall(b"ok")
PY
cat >"$work/probe.py" <<'PY'
import socket
import sys

port = int(sys.argv[1])
with socket.create_connection(("127.0.0.1", port), timeout=2) as connection:
    assert connection.recv(2) == b"ok"
PY
sudo ip netns exec "$ns" python3 "$work/oracle.py" "$work" &
server_pid=$!
for _ in $(seq 1 50); do
  [[ -f "$work/ready" ]] && break
  sleep 0.1
done
test -f "$work/ready"
probe() { sudo ip netns exec "$ns" python3 "$work/probe.py" "$1"; }
probe 39094
probe 49094
# Both endpoints are demonstrably reachable before the policy is installed.
sudo ip netns exec "$ns" nft -f - <<'NFT'
table inet mirrorjam_fixture {
  chain output {
    type filter hook output priority 0; policy drop;
    ct state established,related accept
    ip daddr 127.0.0.1 tcp dport 39094 accept
    counter drop
  }
}
NFT
probe 39094
if probe 49094 >"$work/denied.log" 2>&1; then
  echo 'Unexpected connection to denied endpoint' >&2
  exit 1
fi
test "$(wc -l <"$work/39094")" -eq 2
test "$(wc -l <"$work/49094")" -eq 1
sudo ip netns exec "$ns" nft list chain inet mirrorjam_fixture output | grep -E 'counter packets [1-9][0-9]* bytes [0-9]+ drop'
# Restore reachability for an independent positive control.
sudo ip netns exec "$ns" nft delete table inet mirrorjam_fixture
probe 49094
test "$(wc -l <"$work/49094")" -eq 2
echo 'EGRESS_FIXTURE_VERIFIED: explicit TCP allow and denied connection oracle'
