#!/usr/bin/env python3
"""Experimental POSIX supervisor for the local continuous CLI only."""
import argparse
import signal
import subprocess
import sys
import time

GRACE_SECONDS = 20


def supervise(command, grace=GRACE_SECONDS):
    requested = False

    def request_stop(_signum, _frame):
        nonlocal requested
        requested = True

    previous = {
        sig: signal.signal(sig, request_stop)
        for sig in (signal.SIGTERM, signal.SIGINT)
    }
    child = None
    try:
        if requested:
            return 0
        child = subprocess.Popen(
            command, stdin=subprocess.PIPE, start_new_session=True,
        )
        deadline = None
        while True:
            status = child.poll()
            if status is not None:
                if status == 0 and deadline is None:
                    print("event=supervisor_unexpected_exit", file=sys.stderr, flush=True)
                    return 2
                return status if status >= 0 else 128 - status
            if requested and deadline is None:
                deadline = time.monotonic() + grace
                print("event=supervisor_stop_requested", file=sys.stderr, flush=True)
                try:
                    child.stdin.write(b"\n")
                    child.stdin.flush()
                except BrokenPipeError:
                    pass
                finally:
                    try:
                        child.stdin.close()
                    except BrokenPipeError:
                        pass
            if deadline is not None and time.monotonic() >= deadline:
                print("event=supervisor_shutdown_timeout", file=sys.stderr, flush=True)
                child.kill()
                child.wait()
                return 124
            time.sleep(0.05)
    finally:
        if child is not None:
            if child.poll() is None:
                child.kill()
                child.wait()
            if child.stdin is not None and not child.stdin.closed:
                try:
                    child.stdin.close()
                except BrokenPipeError:
                    pass
        for sig, handler in previous.items():
            signal.signal(sig, handler)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", default="target/debug/mirrorjam")
    parser.add_argument("--config", required=True)
    args = parser.parse_args()
    return supervise([
        args.binary, "run", "--config", args.config,
        "--experimental-local", "--continuous",
    ])


if __name__ == "__main__":
    sys.exit(main())
