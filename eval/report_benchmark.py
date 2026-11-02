"""Summarize measured benchmark runs and draw report-ready charts; never invent data."""
import argparse
import csv
import json
import math
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path


def percentile(values, percentage):
    """Nearest-rank percentile; for n>0, rank = ceil(p*n)."""
    ordered = sorted(values)
    if not ordered:
        return None
    return ordered[max(0, math.ceil(percentage * len(ordered)) - 1)]


def read_csv(path):
    with path.open(encoding="utf-8", newline="") as source:
        return list(csv.DictReader(source))


def progress_rows(path, start, end):
    rows = []
    if not path.is_file():
        return rows
    for line in path.read_text(encoding="utf-8").splitlines():
        event = json.loads(line)
        timestamp = datetime.fromisoformat(event["timestamp"].replace("Z", "+00:00")).astimezone(timezone.utc)
        if start <= timestamp <= end:
            rows.append({"query": event["name"], "batch_id": event["batchId"],
                         "input_rows": event["numInputRows"], "timestamp": timestamp.isoformat()})
    return rows


def summarize(run):
    manifest = json.loads((run / "manifest.json").read_text(encoding="utf-8"))
    start = datetime.fromisoformat(manifest["start_utc"])
    end = datetime.fromisoformat(manifest["end_utc"])
    seconds = manifest["elapsed_s"]
    if seconds <= 0:
        raise ValueError(f"nonpositive duration: {run}")
    base = {key: manifest[key] for key in ("run_id", "solution", "machines")}
    latency = defaultdict(list)
    for row in read_csv(run / "latency_raw.csv"):
        latency[(row["table"], row["event_column"])].append(float(row["latency_s"]))
    latency_summary = [{**base, "table": table, "event_column": column,
                        "rows": len(values), "p50_s": percentile(values, .50), "p95_s": percentile(values, .95),
                        "negative_rows": sum(value < 0 for value in values)}
                       for (table, column), values in sorted(latency.items())]
    # A missing table is explicitly marked missing; it never becomes 0 latency.
    for table in manifest["tables"]:
        if not any(row["table"] == table for row in latency_summary):
            latency_summary.append({**base, "table": table, "event_column": "N/A", "rows": 0,
                                    "p50_s": None, "p95_s": None, "negative_rows": 0})
    produced = defaultdict(int)
    for row in read_csv(run / "kafka_offsets.csv"):
        produced[row["topic"]] += int(row["records"])
    throughput = [{**base, "source": topic, "metric": "kafka_produced",
                   "records": count, "elapsed_s": seconds, "records_per_second": count / seconds}
                  for topic, count in sorted(produced.items())]
    progress = progress_rows(run / "spark_progress.jsonl", start, end)
    input_rows = defaultdict(int)
    for item in progress:
        input_rows[item["query"]] += int(item["input_rows"])
    throughput.extend({**base, "source": name, "metric": "spark_consumed",
                       "records": count, "elapsed_s": seconds, "records_per_second": count / seconds}
                      for name, count in sorted(input_rows.items()))
    cpu, ram = defaultdict(list), defaultdict(list)
    for row in read_csv(run / "docker_stats.csv"):
        cpu[row["container"]].append(float(row["cpu_pct"]))
        ram[row["container"]].append(float(row["memory_mib"]))
    resources = [{**base, "container": container, "cpu_p95_pct": percentile(cpu[container], .95),
                  "ram_peak_mib": max(values), "ram_p95_mib": percentile(values, .95)}
                 for container, values in sorted(ram.items())]
    return manifest, latency_summary, throughput, resources


def chart(rows, path, field, ylabel, group, title):
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    values = [(f"{row['run_id']}/{row[group]}", float(row[field]))
              for row in rows if row[field] not in (None, "")]
    if not values:
        return
    fig, ax = plt.subplots(figsize=(max(8, len(values) * .6), 5))
    ax.bar(range(len(values)), [value for _, value in values])
    ax.set_xticks(range(len(values)), [label for label, _ in values], rotation=60, ha="right")
    ax.set_ylabel(ylabel)
    ax.set_title(title)
    fig.tight_layout()
    fig.savefig(path, dpi=150)
    plt.close(fig)


def write_csv(path, rows):
    if not rows:
        return
    with path.open("w", encoding="utf-8", newline="") as output:
        writer = csv.DictWriter(output, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run_dirs", nargs="+", type=Path)
    parser.add_argument("--output", type=Path, default=Path("eval/results/summary"))
    args = parser.parse_args()
    latency, throughput, resources = [], [], []
    manifests = []
    for run in args.run_dirs:
        manifest, lrows, trows, rrows = summarize(run)
        manifests.append(manifest)
        latency.extend(lrows)
        throughput.extend(trows)
        resources.extend(rrows)
    args.output.mkdir(parents=True, exist_ok=True)
    write_csv(args.output / "latency.csv", latency)
    write_csv(args.output / "throughput.csv", throughput)
    write_csv(args.output / "resources.csv", resources)
    chart(latency, args.output / "latency_p95.png", "p95_s", "seconds", "table", "Observed p95 latency")
    chart(throughput, args.output / "throughput.png", "records_per_second", "records/s", "source",
          "Observed source and Spark throughput")
    chart(resources, args.output / "cpu_p95.png", "cpu_p95_pct", "% of one core", "container", "CPU p95")
    chart(resources, args.output / "ram_peak.png", "ram_peak_mib", "MiB", "container", "Peak RAM")
    (args.output / "summary.json").write_text(json.dumps({
        "runs": [item["run_id"] for item in manifests],
        "note": "A is expected to respond within seconds; B around the 10-minute schedule. These are hypotheses, not observed results.",
        "warning": "No Spark progress = no consumed-throughput observation. Missing table rows are not latency=0. CPU percent is Docker percent of one core, not percent of a configured CPU limit; backlog and unique accepted IDs require separate evidence.",
    }, indent=2) + "\n", encoding="utf-8")
    print(f"Summarized {len(manifests)} measured runs in {args.output}")


if __name__ == "__main__":
    main()