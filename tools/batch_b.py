"""Run the same Spark jobs as solution A against plant_b on a fixed schedule.

The scheduler runs on the host with Docker Compose installed. It never overlaps
cycles; a slow cycle skips missed slots instead of launching concurrent jobs.
"""
import argparse
import json
import re
import subprocess
import time
from datetime import datetime, timezone
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
COMPOSE = ("docker", "compose", "-f", str(ROOT / "docker-compose.dev.yml"))


def timestamp():
    return datetime.now(timezone.utc).isoformat()


def parse_count(output):
    """Parse the single COUNT(*) row emitted by cqlsh; reject ambiguous output."""
    match = re.fullmatch(r"\s*count\s*-+\s*(\d+)\s*\(1 rows?\)\s*", output)
    if not match:
        raise ValueError(f"unexpected cqlsh COUNT output: {output!r}")
    return int(match.group(1))


def job_spec(value):
    """One job:comma-separated tables, e.g. br5_defects:defect_rate,alerts."""
    job, sep, names = value.partition(":")
    if not sep or not re.fullmatch(r"[a-z][a-z0-9_]*", job):
        raise argparse.ArgumentTypeError("expected job:table[,table...] (simple identifiers only)")
    tables = names.split(",")
    if not tables or any(not re.fullmatch(r"[a-z][a-z0-9_]*", name) for name in tables):
        raise argparse.ArgumentTypeError("table list must be comma-separated simple identifiers")
    return job, tables


def run_command(command):
    try:
        return subprocess.run(command, cwd=ROOT, text=True, capture_output=True, check=False)
    except OSError as exc:
        raise RuntimeError(f"cannot start command {command!r}: {exc}") from exc


def count_rows(table):
    command = [*COMPOSE, "exec", "-T", "cassandra", "cqlsh", "-e",
               f"SELECT COUNT(*) FROM plant_b.{table};"]
    result = run_command(command)
    if result.returncode:
        raise RuntimeError(f"count {table} failed ({result.returncode}): {result.stderr}")
    return parse_count(result.stdout)


def cycle(number, jobs, interval):
    entry = {"cycle": number, "scheduled_interval_s": interval,
             "started_utc": timestamp(), "jobs": [], "success": True}
    for job, tables in jobs:
        command = [*COMPOSE, "run", "--rm", "-e", "RUN_MODE=batch", "-e", "KEYSPACE=plant_b",
                   "spark", job]
        item = {"job": job, "tables": tables, "started_utc": timestamp(),
                "command": command, "keyspace": "plant_b", "run_mode": "batch"}
        try:
            result = run_command(command)
            item.update(returncode=result.returncode, finished_utc=timestamp(),
                        stdout=result.stdout, stderr=result.stderr)
            if result.returncode:
                entry["success"] = False
                item["row_counts"] = None
            else:
                item["row_counts"] = {table: count_rows(table) for table in tables}
                if all(count == 0 for count in item["row_counts"].values()):
                    item["count_error"] = "all configured tables have zero rows"
                    entry["success"] = False
        except (RuntimeError, ValueError) as exc:
            item["finished_utc"] = timestamp()
            item["row_counts"] = None
            item["count_error"] = str(exc)
            entry["success"] = False
        entry["jobs"].append(item)
    entry["finished_utc"] = timestamp()
    return entry


def schedule(jobs, interval, max_runs, output):
    """Start at t=0 then every interval from the initial monotonic start."""
    started = time.monotonic()
    slot = 0
    completed = 0
    failures = 0
    output.parent.mkdir(parents=True, exist_ok=True)
    # Append on restart; never discard prior measurements or checkpoints.
    with output.open("a", encoding="utf-8") as log:
        while max_runs is None or completed < max_runs:
            wait = started + slot * interval - time.monotonic()
            if wait > 0:
                time.sleep(wait)
            entry = cycle(completed + 1, jobs, interval)
            entry["slot"] = slot
            log.write(json.dumps(entry, ensure_ascii=False) + "\n")
            log.flush()
            print(f"cycle {completed + 1}: {'OK' if entry['success'] else 'FAILED'}; {entry['finished_utc']}", flush=True)
            failures += not entry["success"]
            completed += 1
            slot += 1
            while started + slot * interval < time.monotonic():
                slot += 1  # missed deadline: never overlap or start a backlog of cycles
    return failures


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--job", type=job_spec, action="append", required=True,
                        help="Repeat job:table[,table...] for each job used in solution A")
    parser.add_argument("--interval", type=int, default=600, help="Seconds between starts (default 600)")
    parser.add_argument("--max-runs", type=int, help="Stop after N cycles; omit to run indefinitely")
    parser.add_argument("--output", type=Path, default=ROOT / "data" / "batch_b_runs.jsonl")
    args = parser.parse_args()
    if args.interval <= 0 or args.max_runs is not None and args.max_runs <= 0:
        parser.error("interval and max-runs must be positive")
    if len({name for name, _ in args.job}) != len(args.job):
        parser.error("each job must appear only once")
    for job, _ in args.job:
        if not (ROOT / "spark" / "jobs" / f"{job}.py").is_file():
            parser.error(f"job does not exist in this checkout: {job}")
        if job == "raw_to_parquet":
            parser.error("raw_to_parquet shares A's output directory; schedule BR Cassandra jobs only")
    try:
        failures = schedule(args.job, args.interval, args.max_runs, args.output)
    except KeyboardInterrupt:
        print("stopped; completed cycles remain in the JSONL log")
    else:
        if failures:
            raise SystemExit(f"{failures} cycle(s) failed; see {args.output}")


if __name__ == "__main__":
    main()