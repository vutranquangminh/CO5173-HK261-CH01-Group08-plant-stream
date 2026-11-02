"""Tests for benchmark arithmetic and report generation; no measured results are fabricated."""
import csv
import json
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import MagicMock

from eval.benchmark import collect_latencies, memory_mib
from eval.report_benchmark import percentile, progress_rows, summarize


class BenchmarkTest(unittest.TestCase):
    def test_percentiles_and_empty(self):
        self.assertIsNone(percentile([], .95))
        self.assertEqual(percentile([5, 1, 4, 2, 3], .50), 3)
        self.assertEqual(percentile([5, 1, 4, 2, 3], .95), 5)

    def test_docker_memory_units(self):
        self.assertEqual(memory_mib("1GiB"), 1024)
        self.assertEqual(memory_mib("512MiB"), 512)
        self.assertAlmostEqual(memory_mib("1GB"), 1000**3 / 1024**2)
        with self.assertRaises(ValueError):
            memory_mib("garbage")

    def test_latency_uses_write_window_and_utc(self):
        start = datetime(2026, 11, 2, tzinfo=timezone.utc)
        session = MagicMock()
        session.execute.return_value = [
            type("Row", (), {"last_event_ts": start.replace(tzinfo=None),
                              "write_ts": start + timedelta(seconds=5)})(),
            type("Row", (), {"last_event_ts": start,
                              "write_ts": start - timedelta(days=1)})(),
        ]
        rows = collect_latencies(session, "plant", start, start + timedelta(seconds=10), ("defect_rate",))
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["latency_s"], 5)

    def test_missing_table_and_missing_progress_never_report_zero_consumed(self):
        with tempfile.TemporaryDirectory() as directory:
            run = Path(directory)
            start = datetime(2026, 11, 2, tzinfo=timezone.utc)
            (run / "manifest.json").write_text(json.dumps({
                "run_id": "test", "solution": "A", "machines": 12,
                "start_utc": start.isoformat(), "end_utc": (start + timedelta(seconds=10)).isoformat(),
                "elapsed_s": 10, "tables": ["defect_rate", "machine_health"],
            }), encoding="utf-8")
            def write(name, fields, values):
                with (run / name).open("w", encoding="utf-8", newline="") as target:
                    writer = csv.DictWriter(target, fieldnames=fields)
                    writer.writeheader()
                    writer.writerows(values)

            write("latency_raw.csv", ("table", "event_column", "latency_s"), [
                {"table": "defect_rate", "event_column": "last_event_ts", "latency_s": "5"}])
            write("kafka_offsets.csv", ("topic", "records"), [{"topic": "qc-results", "records": "100"}])
            write("docker_stats.csv", ("container", "cpu_pct", "memory_mib"), [
                {"container": "ps-kafka", "cpu_pct": "25", "memory_mib": "512"}])
            _, latencies, throughput, resources = summarize(run)
            self.assertIsNone(next(row["p95_s"] for row in latencies if row["table"] == "machine_health"))
            self.assertEqual(len(throughput), 1)
            self.assertEqual(throughput[0]["metric"], "kafka_produced")
            self.assertEqual(throughput[0]["records_per_second"], 10)
            self.assertEqual(resources[0]["ram_peak_mib"], 512)

    def test_progress_counts_only_batches_inside_window(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "progress.jsonl"
            start = datetime(2026, 11, 2, tzinfo=timezone.utc)
            events = [{"timestamp": (start + timedelta(seconds=delta)).isoformat(),
                       "name": "br5:defect_rate", "batchId": index, "numInputRows": 20}
                      for index, delta in enumerate((-1, 5, 20))]
            path.write_text("".join(json.dumps(row) + "\n" for row in events), encoding="utf-8")
            rows = progress_rows(path, start, start + timedelta(seconds=10))
            self.assertEqual(len(rows), 1)
            self.assertEqual(rows[0]["input_rows"], 20)


if __name__ == "__main__":
    unittest.main()