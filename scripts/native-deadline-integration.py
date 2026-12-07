#!/usr/bin/env python3
"""Run the actual Rust supervisor deadline in an isolated test process."""
import json
import signal
import subprocess
import tempfile
import time
from pathlib import Path

build = subprocess.run(
    ["cargo", "test", "--locked", "-p", "mirrorjam-cli", "--bin", "mirrorjam",
     "--no-run", "--message-format=json"],
    check=True, capture_output=True, text=True, timeout=180,
)
executables = [
    event["executable"]
    for event in map(json.loads, build.stdout.splitlines())
    if event.get("reason") == "compiler-artifact"
    and event.get("target", {}).get("name") == "mirrorjam"
    and event.get("profile", {}).get("test")
    and event.get("executable")
]
assert len(executables) == 1, executables
with tempfile.TemporaryDirectory() as directory:
    log_path = Path(directory) / "deadline.log"
    with log_path.open("w") as log:
        child = subprocess.Popen(
            [executables[0], "signals::tests::deadline_child", "--exact", "--ignored", "--nocapture"],
            stdout=log, stderr=log,
        )
        try:
            deadline = time.monotonic() + 10
            while "NATIVE_DEADLINE_READY" not in log_path.read_text():
                assert child.poll() is None
                assert time.monotonic() < deadline
                time.sleep(0.05)
            child.send_signal(signal.SIGTERM)
            assert child.wait(timeout=5) == 124, log_path.read_text()
        finally:
            if child.poll() is None:
                child.kill()
                child.wait(timeout=5)
print("NATIVE_DEADLINE_VERIFIED")
