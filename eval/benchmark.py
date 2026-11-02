"""Collect real Kafka, Cassandra and Docker performance observations.

Run once per solution and machine count. Never substitutes generated data for
missing Kafka or Cassandra observations. See eval/README.md for prerequisites.
"""
import argparse
import csv
import json
import math
import re
import subprocess
import time
from datetime import datetime, timezone
from pathlib import Path


# Columns are deliberately explicit: some lookup tables have no usable event time.
EVENT_COLUMNS = {
    "oee_by_line": "last_event_ts", "machine_health": "last_event_ts",
    "defect_rate": "last_event_ts", "inventory_now": "last_event_ts",
    "sensor_minute": "last_event_ts", "alerts": "ts",
    "defective_bottles": "ts", "batch_trace": "end_ts",
    "material_forecast": "generated_ts",
}
BR_TABLES = tuple(name for name in EVENT_COLUMNS if name != "sensor_minute")
TOPICS = ("sensor-readings", "qc-results", "mes-batches", "erp-inventory", "production-plan")
FIELDS = ("table", "event_column", "event_ts", "write_ts", "latency_s")
UNITS = {"B": 1, "KB": 1000, "MB": 1000**2, "GB": 1000**3,
         "KiB": 1024, "MiB": 1024**2, "GiB": 1024**3}


def utc(value):
    """Treat naive Cassandra timestamps as UTC, never as the host's local time."""
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def memory_mib(text):
    match = re.fullmatch(r"\s*([\d.]+)\s*([KMGT]?i?B)\s*", text)
    if not match or match.group(2) not in UNITS:
        raise ValueError(f"invalid Docker memory usage: {text!r}")
    return float(match.group(1)) * UNITS[match.group(2)] / 1024**2


def kafka_offsets(consumer):
    from kafka import TopicPartition

    offsets = {}
    for topic in TOPICS:
        partitions = consumer.partitions_for_topic(topic)
        if partitions is None:
            raise RuntimeError(f"Kafka topic missing: {topic}")
        keys = [TopicPartition(topic, partition) for partition in sorted(partitions)]
        beginning = consumer.beginning_offsets(keys)
        end = consumer.end_offsets(keys)
        offsets[topic] = {str(tp.partition): {"beginning": beginning[tp], "end": end[tp]} for tp in keys}
    return offsets


def docker_sample(containers):
    command = ["docker", "stats", "--no-stream", "--format", "{{json .}}", *containers]
    result = subprocess.run(command, capture_output=True, text=True, check=True, timeout=30)
    rows = []
    for line in result.stdout.splitlines():
        info = json.loads(line)
        rows.append({"container": info["Name"], "cpu_pct": float(info["CPUPerc"].rstrip("%")),
                     "memory_mib": memory_mib(info["MemUsage"].split("/")[0])})
    if {row["container"] for row in rows} != set(containers):
        raise RuntimeError("not all requested containers are running")
    return rows


def collect_latencies(session, keyspace, start, end, tables):
    """Collect rows written in the observation window (not historical rows)."""
    observations = []
    for table in tables:
        event_col = EVENT_COLUMNS[table]
        # Explicit allowlist above prevents interpolating untrusted table names.
        query = f"SELECT {event_col}, write_ts FROM {keyspace}.{table}"
        rows = session.execute(query)
        for row in rows:
            event_ts, write_ts = getattr(row, event_col), row.write_ts
            if event_ts is None or write_ts is None:
                continue
            event_ts, write_ts = utc(event_ts), utc(write_ts)
            if start <= write_ts <= end:
                observations.append({"table": table, "event_column": event_col,
                                     "event_ts": event_ts.isoformat(), "write_ts": write_ts.isoformat(),
                                     "latency_s": (write_ts - event_ts).total_seconds()})
    return observations


def write_csv(path, fields, rows):
    with path.open("w", encoding="utf-8", newline="") as output:
        writer = csv.DictWriter(output, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--solution", choices=("A", "B"), required=True)
    parser.add_argument("--machines", type=int, choices=(12, 48, 120), required=True)
    parser.add_argument("--run-id", required=True, help="Unique identifier, e.g. a12-run1")
    parser.add_argument("--duration", type=int, default=900, help="Observation seconds (default 900)")
    parser.add_argument("--interval", type=int, default=1, help="Docker sampling seconds")
    parser.add_argument("--kafka", default="127.0.0.1:9092")
    parser.add_argument("--cassandra", default="127.0.0.1")
    parser.add_argument("--container", action="append", required=True,
                        help="Repeat for Kafka, Cassandra, every Spark job and app container")
    parser.add_argument("--spark-progress", action="append", type=Path,
                        help="Repeat for each Spark job's StreamingQuery progress JSONL")
    parser.add_argument("--results", type=Path, default=Path("eval/results"))
    parser.add_argument("--tables", nargs="+", choices=tuple(EVENT_COLUMNS), default=BR_TABLES)
    args = parser.parse_args()
    if args.duration < 1 or args.interval < 1 or not re.fullmatch(r"[A-Za-z0-9_-]+", args.run_id):
        parser.error("duration/interval must be positive; run-id must contain only letters, digits, _ or -")
    output = args.results / args.run_id
    if output.exists():
        parser.error(f"output already exists: {output} (never overwrite a recorded run)")
    for path in args.spark_progress or []:
        if not path.is_file():
            parser.error(f"Spark progress file does not exist: {path}")
    containers = args.container
    if len(containers) != len(set(containers)):
        parser.error("container names must be unique")
    from cassandra.cluster import Cluster
    from kafka import KafkaConsumer

    keyspace = "plant" if args.solution == "A" else "plant_b"
    consumer = KafkaConsumer(bootstrap_servers=args.kafka, consumer_timeout_ms=30000)
    cluster = None
    try:
        cluster = Cluster([args.cassandra], connect_timeout=15)
        session = cluster.connect(keyspace)
        session.default_timeout = 120
        # Fail before timing if an expected table or container is absent.
        for table in args.tables:
            session.execute(f"SELECT {EVENT_COLUMNS[table]}, write_ts FROM {keyspace}.{table} LIMIT 1")
        docker_sample(containers)
        initial = kafka_offsets(consumer)
        start = datetime.now(timezone.utc)
        begun = time.monotonic()
        samples = []
        while True:
            now = datetime.now(timezone.utc)
            for item in docker_sample(containers):
                samples.append({"sample_ts": now.isoformat(), **item})
            remaining = args.duration - (time.monotonic() - begun)
            if remaining <= 0:
                break
            time.sleep(min(args.interval, remaining))
        end = datetime.now(timezone.utc)
        final = kafka_offsets(consumer)
        deltas = []
        for topic in TOPICS:
            for partition, before in initial[topic].items():
                after = final[topic][partition]
                if after["beginning"] > before["end"]:
                    raise RuntimeError(f"retention passed the starting offset for {topic}/{partition}")
                delta = after["end"] - before["end"]
                if delta < 0:
                    raise RuntimeError(f"Kafka offsets decreased for {topic}/{partition}")
                deltas.append({"topic": topic, "partition": partition, "start_offset": before["end"],
                               "end_offset": after["end"], "records": delta,
                               "records_per_second": delta / (end - start).total_seconds()})
        latencies = collect_latencies(session, keyspace, start, end, args.tables)
        if any(not math.isfinite(row["latency_s"]) for row in latencies):
            raise RuntimeError("non-finite latency observed")
        output.mkdir(parents=True)
        write_csv(output / "latency_raw.csv", FIELDS, latencies)
        write_csv(output / "kafka_offsets.csv", tuple(deltas[0]), deltas)
        write_csv(output / "docker_stats.csv", ("sample_ts", "container", "cpu_pct", "memory_mib"), samples)
        (output / "manifest.json").write_text(json.dumps({
            "solution": args.solution, "keyspace": keyspace, "machines": args.machines,
            "run_id": args.run_id, "start_utc": start.isoformat(), "end_utc": end.isoformat(),
            "elapsed_s": (end - start).total_seconds(), "tables": args.tables,
            "kafka": args.kafka, "cassandra": args.cassandra, "containers": containers,
            "spark_progress": [str(path) for path in args.spark_progress or []],
            "note": "Kafka offset deltas are produced records, NOT consumed records. Cassandra contains final upserted rows only."
        }, indent=2) + "\n", encoding="utf-8")
        if args.spark_progress:
            with (output / "spark_progress.jsonl").open("wb") as combined:
                for path in args.spark_progress:
                    content = path.read_bytes()
                    combined.write(content)
                    if content and not content.endswith(b"\n"):
                        combined.write(b"\n")
        print(f"Recorded actual observations in {output}")
    finally:
        consumer.close()
        if cluster is not None:
            cluster.shutdown()


if __name__ == "__main__":
    main()