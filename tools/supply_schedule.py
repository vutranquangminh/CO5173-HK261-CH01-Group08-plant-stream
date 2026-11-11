"""Run one BR8 availableNow pass per hour for each configured keyspace.

This foreground process is the scheduler. A service manager can supervise it;
when stopped/offline, no jobs run. Each keyspace has independent persisted offsets.
"""
import argparse
import os
import subprocess
import threading
import time
from pathlib import Path


def run_once(keyspaces, execute=subprocess.run):
    root = Path(__file__).resolve().parents[1]
    failures = []
    for keyspace in keyspaces:
        env = dict(os.environ, RUN_MODE="batch", KEYSPACE=keyspace)
        result = execute(["docker", "compose", "-f", str(root/"docker-compose.dev.yml"),
                          "run", "--rm", "-e", "SPARK_MASTER=local[2]", "spark", "material_forecast"],
                         cwd=root, env=env, check=False)
        if result.returncode:
            failures.append(keyspace)
    return failures


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--interval-seconds", type=int, default=3600)
    parser.add_argument("--keyspaces", nargs="+", choices=["plant", "plant_b"], default=["plant", "plant_b"])
    parser.add_argument("--once", action="store_true")
    args = parser.parse_args()
    if args.interval_seconds < 1 or len(set(args.keyspaces)) != len(args.keyspaces):
        parser.error("interval must be positive and keyspaces unique")
    root = Path(__file__).resolve().parents[1]/"checkpoints"
    root.mkdir(exist_ok=True)
    # Exclusive file creation prevents two scheduler instances on the same repo.
    # On an unclean host crash inspect/remove this lock only after confirming no
    # runner remains; persistent Spark/journal checkpoints must be retained.
    lock = root/"supply-scheduler.lock"
    descriptor = os.open(lock, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    try:
        os.write(descriptor, str(os.getpid()).encode())
        while True:
            started = time.monotonic()
            failures = run_once(args.keyspaces)
            print(f"BR8 scheduled pass: failed={failures}", flush=True)
            if args.once:
                raise SystemExit(1 if failures else 0)
            # No overlapping passes. A slow/failed pass retries on the next pass,
            # preserving offsets and the journal rather than resetting them.
            threading.Event().wait(max(1, args.interval_seconds-(time.monotonic()-started)))
    except KeyboardInterrupt:
        pass
    finally:
        os.close(descriptor)
        lock.unlink()


if __name__ == "__main__":
    main()
