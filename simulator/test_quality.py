"""QC/MES event contract and rising-defects scenario checks."""
import unittest
from collections import Counter
from datetime import datetime, timedelta, timezone

from simulator.quality import QualityGenerator
from simulator.quality_fixture import fixture


class QualityGeneratorTest(unittest.TestCase):
    anchor = datetime(2026, 11, 2, 1, 30, tzinfo=timezone.utc)

    def test_qc_and_mes_share_batch_id_and_produce_expected_rate(self):
        records = fixture(self.anchor, 120)
        qc = [row["value"] for row in records if row["topic"] == "qc-results"]
        mes = [row["value"] for row in records if row["topic"] == "mes-batches"]
        self.assertEqual(len(qc), 3600)
        self.assertEqual(len(mes), 9)  # 3 starts + 3 ends + 3 starts
        self.assertEqual({row["batch_id"] for row in qc}, {row["batch_id"] for row in mes})
        self.assertEqual(len({row["bottle_id"] for row in qc}), len(qc))
        self.assertEqual([row["seq_no"] for row in qc], list(range(1, 3601)))
        self.assertEqual([row["seq_no"] for row in mes], list(range(1, 10)))
        for row in mes:
            self.assertEqual(len({lot["material"] for lot in row["lots"]}), len(row["lots"]))
            self.assertIsNotNone(datetime.fromisoformat(row["ts"]).utcoffset())

        l1 = [row for row in qc if row["line"] == "L1"]
        first = [row for row in l1 if datetime.fromisoformat(row["ts"]) < self.anchor + timedelta(minutes=1)]
        second = [row for row in l1 if datetime.fromisoformat(row["ts"]) >= self.anchor + timedelta(minutes=1)]
        self.assertEqual((len(first), len(second)), (600, 600))
        self.assertLess(sum(row["result"] != "OK" for row in first) / 600, 0.05)
        self.assertEqual(sum(row["result"] != "OK" for row in second) / 600, 0.30)
        self.assertEqual({row["score"] for row in second if row["result"] != "OK"}, {0.25})

    def test_topics_keys_and_valid_fields(self):
        records = fixture(self.anchor, 2)
        for row in records:
            topic, key, value = row["topic"], row["key"], row["value"]
            self.assertEqual(key, value["line"] if topic == "qc-results" else value["batch_id"])
            self.assertIsNotNone(datetime.fromisoformat(value["ts"]).utcoffset())
            self.assertGreater(value["seq_no"], 0)
            if topic == "qc-results":
                self.assertIn(value["result"], {"OK", "CAP", "LABEL", "FILL"})
                self.assertTrue(0 <= value["score"] <= 1)
        self.assertEqual(Counter(row["topic"] for row in records), {"mes-batches": 3, "qc-results": 60})

    def test_deterministic_and_clock_validation(self):
        self.assertEqual(fixture(self.anchor, 4), fixture(self.anchor, 4))
        generator = QualityGenerator()
        with self.assertRaises(ValueError):
            generator.tick(self.anchor.replace(tzinfo=None))
        with self.assertRaises(ValueError):
            generator.tick(self.anchor, "unknown")
        generator.tick(self.anchor)
        with self.assertRaises(ValueError):
            generator.tick(self.anchor)
        with self.assertRaises(ValueError):
            fixture(self.anchor, 0)


if __name__ == "__main__":
    unittest.main()