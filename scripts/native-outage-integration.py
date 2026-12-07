#!/usr/bin/env python3
"""Native signal during a target outage; independent durable checkpoint oracle."""
import os
import signal
import subprocess
import tempfile
import time
from pathlib import Path

COMPOSE = ["docker", "compose", "-f", "spikes/kafka-client/compose.yaml"]
CLI = ["target/debug/mirrorjam", "run", "--config",
       "examples/local-experimental.yaml", "--experimental-local"]


def kafka(port, tool, *args, data=None):
    return subprocess.run(
        ["docker", "run", "--rm", "-i", "--network", "host",
         "apache/kafka:4.0.2", f"/opt/kafka/bin/kafka-{tool}.sh",
         "--bootstrap-server", f"127.0.0.1:{port}", *args],
        input=data, text=True, capture_output=True, check=True, timeout=40,
    ).stdout


def checkpoint():
    result = kafka(19092, "consumer-groups", "--describe", "--group", "mirrorjam-cli-local")
    for line in result.splitlines():
        fields = line.split()
        if len(fields) >= 4 and fields[1:3] == ["mirrorjam.cli.input", "0"]:
            return int(fields[3])
    raise AssertionError("missing durable checkpoint")


def watermark():
    return kafka(29092, "get-offsets", "--topic", "mirrorjam.cli.output", "--time", "-1").strip()


def wait_ready(process, path):
    deadline = time.monotonic() + 60
    while "event=runtime_ready" not in path.read_text():
        assert process.poll() is None, path.read_text()
        assert time.monotonic() < deadline, path.read_text()
        time.sleep(0.05)


assert checkpoint() == 8
assert watermark() == "mirrorjam.cli.output:0:8"
with tempfile.TemporaryDirectory() as directory:
    path = Path(directory) / "outage.log"
    with path.open("w") as log:
        worker = subprocess.Popen(CLI + ["--continuous", "--signals"],
                                  stdin=subprocess.DEVNULL, stdout=log, stderr=log,
                                  env={**os.environ, "MIRRORJAM_EXPERIMENTAL_DELIVERY_EVENTS": "1"})
        paused = False
        try:
            wait_ready(worker, path)
            subprocess.run(COMPOSE + ["pause", "target"], check=True, timeout=30)
            paused = True
            # The target cannot acknowledge while paused. Publish only after pause.
            kafka(19092, "console-producer", "--topic", "mirrorjam.cli.input",
                  "--producer-property", "acks=all", data="native-outage\n")
            # Require evidence of delivery admission, not an arbitrary sleep.
            deadline = time.monotonic() + 20
            while "event=delivery_started" not in path.read_text():
                assert worker.poll() is None, path.read_text()
                assert time.monotonic() < deadline, path.read_text()
                time.sleep(0.02)
            worker.send_signal(signal.SIGTERM)
            assert worker.wait(timeout=30) == 2, path.read_text()
            assert "event=runtime_failed" in path.read_text()
            assert "event=runtime_stopped" not in path.read_text()
            assert checkpoint() == 8
        finally:
            if worker.poll() is None:
                worker.kill()
                worker.wait(timeout=10)
            if paused:
                subprocess.run(COMPOSE + ["unpause", "target"], check=True, timeout=30)
            print(path.read_text())
# Ambiguous delivery could have reached the paused broker's socket buffers.
# Before restart accept zero or one copy, but never an advanced source checkpoint.
before = watermark()
assert before in ("mirrorjam.cli.output:0:8", "mirrorjam.cli.output:0:9"), before
subprocess.run(CLI + ["--max-records", "1"], check=True, timeout=150)
assert checkpoint() == 9
after = watermark()
assert after in ("mirrorjam.cli.output:0:9", "mirrorjam.cli.output:0:10"), after
count = int(after.rsplit(":", 1)[1])
records = kafka(29092, "console-consumer", "--topic", "mirrorjam.cli.output",
                "--from-beginning", "--max-messages", str(count), "--timeout-ms", "20000").splitlines()
assert records[:8] == ["first", "second", "continuous-first", "continuous-second",
                       "sigterm", "sigint", "native-term", "native-int"]
assert records[8:] in (["native-outage"], ["native-outage", "native-outage"])
print("NATIVE_OUTAGE_VERIFIED: no unconfirmed checkpoint; at-least-once recovery")
