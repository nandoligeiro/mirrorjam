#!/usr/bin/env python3
"""Exercise actual continuous CLI stop and restart against disposable brokers."""
import subprocess
import tempfile
import time
from pathlib import Path


def kafka(port, tool, *args, data=None):
    return subprocess.run(
        [
            "docker", "run", "--rm", "-i", "--network", "host",
            "apache/kafka:4.0.2", f"/opt/kafka/bin/kafka-{tool}.sh",
            "--bootstrap-server", f"127.0.0.1:{port}", *args,
        ],
        input=data, text=True, capture_output=True, check=True, timeout=40,
    ).stdout


def checkpoint():
    output = kafka(19092, "consumer-groups", "--describe", "--group", "mirrorjam-cli-local")
    for line in output.splitlines():
        fields = line.split()
        if len(fields) >= 4 and fields[1:3] == ["mirrorjam.cli.input", "0"]:
            return int(fields[3])
    return None


def watermark():
    return kafka(29092, "get-offsets", "--topic", "mirrorjam.cli.output", "--time", "-1").strip()


def wait_until(predicate, process, seconds=60):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        assert process.poll() is None, "continuous process exited unexpectedly"
        if predicate():
            return
        time.sleep(0.2)
    raise AssertionError("continuous fixture deadline exceeded")


def session(directory, label, expected):
    with (directory / f"{label}.log").open("w+") as log:
        process = subprocess.Popen(
            [
                "target/debug/mirrorjam", "run", "--config",
                "examples/local-experimental.yaml", "--experimental-local", "--continuous",
            ],
            stdin=subprocess.PIPE, stdout=log, stderr=log,
        )
        try:
            wait_until(lambda: "event=runtime_ready" in Path(log.name).read_text(), process)
            kafka(19092, "console-producer", "--topic", "mirrorjam.cli.input",
                  "--producer-property", "acks=all", data=label + "\n")
            wait_until(lambda: checkpoint() == expected, process)
            assert watermark() == f"mirrorjam.cli.output:0:{expected}"
            assert process.stdin is not None
            process.stdin.write(b"\n")
            process.stdin.flush()
            assert process.wait(timeout=15) == 0
            output = Path(log.name).read_text()
            assert "event=runtime_draining" in output
            assert "event=runtime_stopped" in output
            assert "mirrorjam_records_checkpointed_total 1" in output
            assert checkpoint() == expected
            assert watermark() == f"mirrorjam.cli.output:0:{expected}"
        finally:
            if process.poll() is None:
                process.kill()
                process.wait(timeout=10)
            if process.stdin is not None:
                process.stdin.close()
            print(Path(log.name).read_text())


assert checkpoint() == 2
assert watermark() == "mirrorjam.cli.output:0:2"
with tempfile.TemporaryDirectory() as temporary:
    directory = Path(temporary)
    session(directory, "continuous-first", 3)
    session(directory, "continuous-second", 4)
actual = kafka(29092, "console-consumer", "--topic", "mirrorjam.cli.output",
               "--from-beginning", "--max-messages", "4", "--timeout-ms", "20000")
assert actual.splitlines() == ["first", "second", "continuous-first", "continuous-second"]
print("CONTINUOUS_VERIFIED: cooperative stop, durable restart, exact payload sequence")
