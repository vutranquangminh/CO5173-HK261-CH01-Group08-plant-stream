"""Comparison integrity tests; synthetic fixtures remain in temporary directories."""
import json
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from eval.compare_ab import CRITERIA, file_hash, load_evidence, make_tables, render_markdown
from eval.run_ab import run, validate


class CompareABTest(unittest.TestCase):
    def test_all_plan_criteria_are_present_without_measurements(self):
        details, summary = make_tables([])
        self.assertEqual(details, [])
        self.assertEqual(len(summary), 10)
        self.assertEqual(len(CRITERIA), 10)
        self.assertEqual({row["category"] for row in summary},
                         {"Data correctness", "Performance", "Effectiveness"})
        self.assertTrue(all(row["A_status"] == row["B_status"] == "BLOCKED"
                            for row in summary))
        self.assertIn("Eight-BR checklist", render_markdown(summary))

    def test_pair_requires_same_fixture_and_repetition(self):
        def record(solution, fixture, repetition=1):
            return dict(criterion="input_completeness", solution=solution,
                        run_id=f"{solution}{repetition}", workload_machines=12,
                        scenario="normal", repetition=repetition, input_sha256=fixture,
                        metric="0 missing", evidence_path="raw/check.json")

        left = record("A", "a" * 64)
        right = record("B", "b" * 64)
        details, _ = make_tables([left, right], approved=True)
        self.assertTrue(all(row["status"] == "BLOCKED" for row in details))
        right["input_sha256"] = left["input_sha256"]
        right["repetition"] = 2
        details, _ = make_tables([left, right], approved=True)
        self.assertTrue(all(row["status"] == "BLOCKED" for row in details))
        right["repetition"] = 1
        details, summary = make_tables([left, right], approved=True)
        self.assertTrue(all(row["status"] == "OBSERVED" for row in details))
        self.assertEqual(summary[0]["A_status"], "OBSERVED")
        self.assertNotIn("PASS", render_markdown(summary))
        details, _ = make_tables([left, right], approved=False)
        self.assertTrue(all(row["status"] == "BLOCKED" for row in details))

    def test_hash_missing_and_tampered_evidence_fail(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "raw").mkdir()
            evidence = root / "raw" / "count.txt"
            evidence.write_text("measured count: 12\n", encoding="utf-8")
            record = dict(criterion="eight_br_checklist", solution="A", run_id="a12-1",
                          workload_machines=12, scenario="normal", input_sha256="a" * 64,
                          metric="6/8", evidence_path="raw/count.txt",
                          evidence_sha256=file_hash(evidence))
            listing = root / "evidence.jsonl"
            listing.write_text(json.dumps(record) + "\n", encoding="utf-8")
            self.assertEqual(len(load_evidence(listing, root)), 1)
            evidence.write_text("altered", encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "hash mismatch"):
                load_evidence(listing, root)
            record["evidence_path"] = "../escape.txt"
            listing.write_text(json.dumps(record) + "\n", encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "inside results"):
                load_evidence(listing, root)

    def test_performance_requires_all_scales_even_if_three_pairs_at_one_scale(self):
        rows = [dict(criterion="end_to_end_latency", solution=side,
                     run_id=f"{side}{repeat}", workload_machines=12, scenario="normal",
                     repetition=repeat, input_sha256="a" * 64, metric="p95: 2 s",
                     evidence_path="raw/latency.csv")
                for repeat in (1, 2, 3) for side in ("A", "B")]
        details, summary = make_tables(rows, approved=True)
        self.assertEqual(len(details), 6)
        latency = next(row for row in summary if row["criterion"] == "End-to-end latency")
        self.assertEqual(latency["A_status"], "BLOCKED")
        self.assertEqual(latency["B_status"], "BLOCKED")

    def test_runner_uses_same_fixture_and_isolated_modes(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            fixture = root / "fixture.json"
            fixture.write_text('{"seed":42}', encoding="utf-8")
            commands = {stage: [sys.executable, "-c", "print('ok')"]
                        for stage in ("reset", "replay", "measure", "correctness", "effectiveness")}
            commands["reset"] = [sys.executable, "-c", "import sys; print(sys.argv[1])", "{keyspace}"]
            commands["replay"] = [sys.executable, "-c", "import sys; print(sys.argv[1])", "{fixture}"]
            config = dict(fixture=str(fixture), machines=12, scenario="normal", repetition=1,
                          commands=commands)
            validate(config)
            destination = root / "raw"
            self.assertEqual(run(config, destination), file_hash(fixture))
            a = json.loads((destination / "normal-12-r1-a" / "suite_manifest.json").read_text())
            b = json.loads((destination / "normal-12-r1-b" / "suite_manifest.json").read_text())
            self.assertEqual(a["input_sha256"], b["input_sha256"])
            self.assertEqual((a["keyspace"], b["keyspace"]), ("plant", "plant_b"))
            self.assertEqual((a["run_mode"], b["run_mode"]), ("stream", "batch"))
            with self.assertRaises(FileExistsError):
                run(config, destination)

    def test_runner_stops_before_b_when_fixture_changes(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            fixture = root / "fixture.json"
            fixture.write_text("first", encoding="utf-8")
            commands = {stage: [sys.executable, "-c", "print('ok')"]
                        for stage in ("reset", "replay", "measure", "correctness", "effectiveness")}
            commands["reset"] = [sys.executable, "-c", "print('ok')", "{keyspace}"]
            commands["replay"] = [sys.executable, "-c", "import sys; print(sys.argv[1])", "{fixture}"]
            config = dict(fixture=str(fixture), machines=12, scenario="normal", repetition=1,
                          commands=commands)
            original = file_hash
            calls = 0

            def changed(path):
                nonlocal calls
                calls += 1
                if calls == 4:
                    fixture.write_text("changed", encoding="utf-8")
                return original(path)

            with patch("eval.run_ab.file_hash", side_effect=changed):
                with self.assertRaisesRegex(RuntimeError, "fixture changed"):
                    run(config, root / "raw")
            self.assertFalse((root / "raw" / "normal-12-r1-b").exists())


if __name__ == "__main__":
    unittest.main()