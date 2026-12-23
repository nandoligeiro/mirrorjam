#!/usr/bin/env python3
"""Linux process-level tests, independent of Kafka and native worker threads."""
import importlib.util
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import time

SCRIPT = Path(__file__).with_name("supervise-group.py")


def child(mode, marker):
    spec = importlib.util.spec_from_file_location("supervisor", SCRIPT)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    worker = (
        "import os, signal, sys, time; "
        "signal.signal(signal.SIGTERM, "
        + ("lambda *_: sys.exit(0)" if mode == "graceful" else "signal.SIG_IGN")
        + "); "
        "open(sys.argv[1], 'w').write(str(os.getpid())); "
        "time.sleep(60)"
    )
    return module.supervise([sys.executable, "-c", worker, marker], grace=0.5)


def test(mode, expected):
    with tempfile.TemporaryDirectory() as directory:
        marker = Path(directory) / "ready"
        proc = subprocess.Popen([sys.executable, __file__, mode, str(marker)])
        pid = None
        try:
            deadline = time.monotonic() + 5
            while not marker.exists() or not marker.read_text():
                assert proc.poll() is None
                assert time.monotonic() < deadline
                time.sleep(0.02)
            pid = int(marker.read_text())
            started = time.monotonic()
            proc.send_signal(signal.SIGTERM)
            assert proc.wait(timeout=5) == expected
            assert time.monotonic() - started < 4
            assert not Path(f"/proc/{pid}").exists(), "worker not reaped"
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait(timeout=2)
            if pid is not None and Path(f"/proc/{pid}").exists():
                try:
                    os.killpg(pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass


if __name__ == "__main__":
    if len(sys.argv) == 3:
        sys.exit(child(sys.argv[1], sys.argv[2]))
    test("graceful", 0)
    test("stuck", 124)
    print("GROUP_SUPERVISOR_VERIFIED")
