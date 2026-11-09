"""Scheduler tests: no Kafka/Cassandra required."""
import argparse
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from tools import batch_b


class BatchBTest(unittest.TestCase):
    def test_job_spec_rejects_shell_input(self):
        self.assertEqual(batch_b.job_spec("template_job:sensor_minute"),
                         ("template_job", ["sensor_minute"]))
        for value in ("x", "x:a;rm", "x:y-z", "x:", "x:foo,"):
            with self.assertRaises(argparse.ArgumentTypeError):
                batch_b.job_spec(value)

    def test_count_parser(self):
        self.assertEqual(batch_b.parse_count("\n count\n-------\n 12\n\n(1 rows)\n"), 12)
        with self.assertRaises(ValueError):
            batch_b.parse_count("unexpected")

    @patch.object(batch_b, "run_command")
    def test_cycle_runs_batch_b_then_counts(self, execute):
        execute.side_effect = [
            type("Result", (), {"returncode": 0, "stdout": "done", "stderr": ""})(),
            type("Result", (), {"returncode": 0, "stdout": "count\n-----\n 2\n(1 rows)", "stderr": ""})(),
        ]
        result = batch_b.cycle(1, [("template_job", ["sensor_minute"])], 600)
        self.assertTrue(result["success"])
        self.assertEqual(result["jobs"][0]["row_counts"], {"sensor_minute": 2})
        command = execute.call_args_list[0].args[0]
        self.assertIn("RUN_MODE=batch", command)
        self.assertIn("KEYSPACE=plant_b", command)

    @patch.object(batch_b, "run_command")
    def test_zero_rows_is_not_a_successful_cycle(self, execute):
        execute.side_effect = [
            type("Result", (), {"returncode": 0, "stdout": "done", "stderr": ""})(),
            type("Result", (), {"returncode": 0, "stdout": "count\n-----\n 0\n(1 rows)", "stderr": ""})(),
        ]
        result = batch_b.cycle(1, [("template_job", ["sensor_minute"])], 600)
        self.assertFalse(result["success"])
        self.assertEqual(result["jobs"][0]["row_counts"], {"sensor_minute": 0})

    @patch.object(batch_b, "run_command", side_effect=RuntimeError("Docker unavailable"))
    def test_command_failure_is_recorded(self, execute):
        result = batch_b.cycle(1, [("template_job", ["sensor_minute"])], 600)
        self.assertFalse(result["success"])
        self.assertIn("Docker unavailable", result["jobs"][0]["count_error"])
        self.assertIn("finished_utc", result["jobs"][0])

    @patch.object(batch_b, "cycle")
    def test_two_cycles_write_separate_evidence(self, execute):
        execute.side_effect = [
            {"cycle": n, "success": True, "finished_utc": "2026-11-02T00:00:00+00:00"}
            for n in (1, 2)
        ]
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "runs.jsonl"
            batch_b.schedule([("template_job", ["sensor_minute"])], .01, 2, output)
            rows = [json.loads(line) for line in output.read_text(encoding="utf-8").splitlines()]
            self.assertEqual([row["slot"] for row in rows], [0, 1])
            self.assertEqual([row["cycle"] for row in rows], [1, 2])


if __name__ == "__main__":
    unittest.main()