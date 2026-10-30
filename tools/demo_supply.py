"""Bring up the local app and replay the controlled BR7/BR8 demo in A and B."""
import argparse
import subprocess
from datetime import datetime, timedelta, timezone
from pathlib import Path


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    today = datetime.now(timezone(timedelta(hours=7))).date()
    parser.add_argument("--anchor", default=f"{today.isoformat()}T00:00:00+07:00")
    args = parser.parse_args()
    anchor = datetime.fromisoformat(args.anchor)
    if anchor.utcoffset() != timedelta(hours=7) or anchor.time().isoformat() != "00:00:00":
        parser.error("anchor must be midnight with +07:00 offset")
    root = Path(__file__).resolve().parents[1]
    # Stable IDs per fixture day: same-day reruns replay; another day gets a
    # higher sequence range and may revise overlapping synthetic history points.
    # Revision 2 includes the next midnight counter, not 23:59:59. Use new
    # identities when upgrading an existing demo journal (never mutate payloads).
    sequence_start = anchor.date().toordinal()*1000+101
    compose = ["docker", "compose", "-f", str(root/"docker-compose.dev.yml"),
               "-f", str(root/"docker-compose.app.yml"), "--profile", "app"]

    def run(*arguments):
        subprocess.run([*compose, *arguments], cwd=root, check=True)

    run("up", "-d", "--wait", "kafka", "cassandra")
    run("run", "--rm", "kafka-init")
    run("run", "--rm", "cassandra-init")
    # Fixed shell text; the anchor is a separate positional argument, not code.
    run("run", "--rm", "--entrypoint", "sh", "producer", "-c",
        'pip install -q --disable-pip-version-check kafka-python==2.3.3 && '
        'exec python -m simulator.supply_fixture --bootstrap kafka:29092 --anchor "$1" --seq-start "$2"',
        "fixture", args.anchor, str(sequence_start))
    for keyspace in ["plant", "plant_b"]:
        for job in ["material_shortage", "material_forecast"]:
            run("run", "--rm", "-e", "RUN_MODE=batch", "-e", f"KEYSPACE={keyspace}",
                "-e", "SPARK_MASTER=local[2]", "spark", job)
    run("up", "-d", "--build", "--wait", "backend", "frontend")
    print(f"Supply demo ready: http://127.0.0.1:8088/supply ; day={anchor.date()} ; source=Spring API")
    print("BR7/BR8 have real pipeline data. BR1-BR6 still require the other owners' jobs.")


if __name__ == "__main__":
    main()
