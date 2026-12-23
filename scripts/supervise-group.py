#!/usr/bin/env python3
"""Experimental group-worker supervisor; not a production activation command."""
import argparse
import os
import signal
import subprocess
import time
import sys


def supervise(command, grace=20, *, ready=None):
    if not 0 < grace <= 60:
        raise ValueError("invalid shutdown grace")
    requested = False

    def stop(_signal, _frame):
        nonlocal requested
        requested = True

    previous = {}
    child = None
    try:
        for sig in (signal.SIGTERM, signal.SIGINT):
            previous[sig] = signal.signal(sig, stop)
        if requested:
            return 0
        child = subprocess.Popen(command, stdin=subprocess.DEVNULL, start_new_session=True)
        if ready is not None:
            ready(child.pid)
        deadline = None
        while True:
            status = child.poll()
            if status is not None:
                if status == 0 and deadline is None:
                    return 2
                return status if status >= 0 else 128 - status
            if requested and deadline is None:
                deadline = time.monotonic() + grace
                try:
                    os.killpg(child.pid, signal.SIGTERM)
                except ProcessLookupError:
                    pass
            if deadline is not None and time.monotonic() >= deadline:
                try:
                    os.killpg(child.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                # Reaping is bounded too; never report successful drain on timeout.
                try:
                    child.wait(timeout=2)
                except subprocess.TimeoutExpired:
                    pass
                return 124
            time.sleep(0.02)
    finally:
        if child is not None and child.poll() is None:
            try:
                os.killpg(child.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            try:
                child.wait(timeout=2)
            except subprocess.TimeoutExpired:
                pass
        for sig, handler in previous.items():
            signal.signal(sig, handler)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", default="target/debug/mirrorjam")
    parser.add_argument("--config", required=True)
    parser.add_argument("--ack-external-egress", action="store_true", required=True)
    args = parser.parse_args()
    return supervise([
        args.binary, "run", "--config", args.config,
        "--experimental-secure", "--continuous", "--signals",
        "--ack-external-egress",
    ])


if __name__ == "__main__":
    sys.exit(main())
