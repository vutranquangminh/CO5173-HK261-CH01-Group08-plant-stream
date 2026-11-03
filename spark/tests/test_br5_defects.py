"""Local Spark transform checks for BR5; no Kafka or Cassandra is required."""
import sys
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from common.config import CFG
from common.schemas import QC_SCHEMA
from common.session import get_spark
from jobs.br5_defects import defect_rate_alerts, defect_rates, defective_bottles


class BR5TransformsTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = get_spark("br5_defects_test")
        cls.minute = datetime(2026, 11, 2, 1, 30, tzinfo=timezone.utc)

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def qc(self, results):
        rows = [
            (self.minute, line, n, f"{line}-{n}", f"batch-{line}", result, 0.9)
            for n, (line, result) in enumerate(results, start=1)
        ]
        return self.spark.createDataFrame(rows, QC_SCHEMA)

    def test_counts_types_and_line_isolation(self):
        qc = self.qc([("L1", "OK")] * 17 + [("L1", "CAP"), ("L1", "LABEL"), ("L1", "CAP")]
                     + [("L2", "OK")] * 9 + [("L2", "LABEL")])
        actual = {row.line: row for row in defect_rates(qc).collect()}
        self.assertEqual(set(actual), {"L1", "L2"})
        self.assertEqual((actual["L1"].total, actual["L1"].defects), (20, 3))
        self.assertAlmostEqual(actual["L1"].defect_rate, 0.15)
        self.assertEqual(actual["L1"].defects_by_type, {"CAP": 2, "LABEL": 1})
        self.assertEqual((actual["L2"].total, actual["L2"].defects), (10, 1))
        self.assertEqual(actual["L2"].defects_by_type, {"LABEL": 1})
        self.assertEqual(actual["L1"].minute_ts, self.minute.replace(tzinfo=None))
        self.assertEqual(len(defective_bottles(qc).collect()), 4)

    def test_alert_only_when_rate_exceeds_threshold(self):
        self.assertEqual(CFG.defect_rate_threshold, 0.05)
        qc = self.qc([("L1", "OK")] * 19 + [("L1", "CAP")]
                     + [("L2", "OK")] * 18 + [("L2", "LABEL"), ("L2", "CAP")])
        alerts = defect_rate_alerts(defect_rates(qc)).collect()
        self.assertEqual(len(alerts), 1)
        self.assertEqual((alerts[0].target, alerts[0].kind, alerts[0].br), ("L2", "DEFECT_RATE_HIGH", "BR5"))
        self.assertAlmostEqual(alerts[0].value, 0.10)
        self.assertAlmostEqual(alerts[0].threshold, 0.05)

    def test_bottle_identity_and_filter(self):
        qc = self.qc([("L1", "OK"), ("L1", "CAP"), ("L2", "LABEL")])
        bottles = defective_bottles(qc).collect()
        self.assertEqual({row.bottle_id for row in bottles}, {"L1-2", "L2-3"})
        self.assertEqual({row.batch_id for row in bottles}, {"batch-L1", "batch-L2"})
        self.assertEqual({row.result for row in bottles}, {"CAP", "LABEL"})

    def test_no_defects_has_zero_rate_and_no_alert(self):
        qc = self.qc([("L1", "OK"), ("L1", "OK")])
        rate = defect_rates(qc).collect()[0]
        self.assertEqual((rate.total, rate.defects, rate.defect_rate), (2, 0, 0.0))
        self.assertEqual(rate.defects_by_type, {})
        self.assertEqual(defect_rate_alerts(defect_rates(qc)).count(), 0)
        self.assertEqual(defective_bottles(qc).count(), 0)

    def test_rising_defects_produces_alert_in_later_minute(self):
        rows = []
        for n in range(20):
            rows.append((self.minute, "L1", n + 1, f"L1-{n}", "batch-L1", "OK", 0.9))
        for n in range(20, 40):
            result = "CAP" if n < 24 else "OK"
            rows.append((self.minute + timedelta(minutes=1), "L1", n + 1,
                         f"L1-{n}", "batch-L1", result, 0.9))
        qc = self.spark.createDataFrame(rows, QC_SCHEMA)
        rates = defect_rates(qc).collect()
        self.assertEqual(sorted(row.defect_rate for row in rates), [0.0, 0.2])
        alerts = defect_rate_alerts(defect_rates(qc)).collect()
        self.assertEqual(len(alerts), 1)
        self.assertEqual(alerts[0].ts, self.minute.replace(tzinfo=None) + timedelta(minutes=1))
        self.assertEqual(alerts[0].kind, "DEFECT_RATE_HIGH")


if __name__ == "__main__":
    unittest.main()