#!/usr/bin/env python3
"""Verify process deadline escalation without a broker or native dependency."""
import subprocess
import sys
import tempfile
import time
import signal
from pathlib import Path

with tempfile.TemporaryDirectory() as temporary:
    ready = Path(temporary) / "ready"
    # Load the supervisor as a module to shorten only the synthetic deadline.
    code = """
import runpy
import sys
module = runpy.run_path('scripts/supervise-local.py')
sys.exit(module['supervise']([
    sys.executable, '-c',
    'import pathlib,time,sys; pathlib.Path(sys.argv[1]).write_text(str(__import__("os").getpid())); time.sleep(60)',
    sys.argv[1],
], grace=0.5))
"""
    process = subprocess.Popen(
        [sys.executable, "-c", code, str(ready)],
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
    )
    try:
        deadline = time.monotonic() + 10
        while not ready.exists():
            assert process.poll() is None
            assert time.monotonic() < deadline
            time.sleep(0.05)
        pid = int(ready.read_text())
        process.send_signal(signal.SIGTERM)
        _, stderr = process.communicate(timeout=10)
        assert process.returncode == 124, stderr
        assert "event=supervisor_shutdown_timeout" in stderr
        assert not Path(f"/proc/{pid}").exists(), "worker was not reaped"
    finally:
        if process.poll() is None:
            process.kill()
            process.wait(timeout=10)
print("SUPERVISOR_TIMEOUT_VERIFIED")
