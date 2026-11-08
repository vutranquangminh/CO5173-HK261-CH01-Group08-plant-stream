"""BR6 batch trace checks with deterministic in-memory Spark data."""
import sys
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from common.schemas import MES_SCHEMA, QC_SCHEMA, SENSOR_SCHEMA
from common.session import get_spark
from jobs.br6_batch_trace import trace_rows


class BatchTraceTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = get_spark("br6_batch_trace_test")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_finished_batches_join_qc_lots_and_machines(self):
        start = datetime(2026, 11, 2, tzinfo=timezone.utc)
        end = start + timedelta(minutes=1)
        later = end + timedelta(minutes=1)
        lots = [{"material": "CAP", "lot_id": "CAP-42"}, {"material": "LABEL", "lot_id": "LABEL-7"}]
        mes = self.spark.createDataFrame([
            (start, 1, "B1", "L1", "WATER_500ML", start, None, lots),
            (end, 2, "B1", "L1", "WATER_500ML", start, end, lots),
            (end, 2, "B1", "L1", "WATER_500ML", start, end, lots),
            (later, 3, "B2", "L1", "WATER_500ML", end, later, lots),
        ], MES_SCHEMA)
        qc = self.spark.createDataFrame([
            (start, "L1", 1, "bottle1", "B1", "OK", 0.9),
            (start + timedelta(seconds=30), "L1", 2, "bottle2", "B1", "CAP", 0.2),
            (start + timedelta(seconds=30), "L1", 2, "bottle2", "B1", "CAP", 0.2),
            (end, "L1", 3, "bottle3", "B2", "OK", 0.9),
            (start, "L2", 4, "bottle4", "B1", "LABEL", 0.1),
        ], QC_SCHEMA)

        def sensor(ts, line, machine, vibration, temp):
            return (ts, line, machine, 1, "RUN", 1, vibration, temp, 3.0, 10.0)

        sensors = self.spark.createDataFrame([
            sensor(start, "L1", "L1-MIXER", 0.1, 20.0),
            sensor(start, "L1", "L1-MIXER", 0.1, 20.0),
            sensor(start + timedelta(seconds=30), "L1", "L1-FILLER", 0.9, 40.0),
            sensor(end, "L1", "L1-FILLER", 10.0, 80.0),
            sensor(start, "L2", "L2-FILLER", 20.0, 90.0),
        ], SENSOR_SCHEMA)
        actual = {row.batch_id: row for row in trace_rows(mes, qc, sensors).collect()}
        self.assertEqual(set(actual), {"B1", "B2"})
        first = actual["B1"]
        self.assertEqual(first.lots, {"CAP": "CAP-42", "LABEL": "LABEL-7"})
        self.assertEqual((first.bottles_total, first.defects, first.defect_rate), (2, 1, 0.5))
        self.assertAlmostEqual(first.vibration_avg, 0.5)
        self.assertAlmostEqual(first.temp_avg, 30.0)
        self.assertEqual(first.worst_machine, "L1-FILLER")
        self.assertEqual((actual["B2"].bottles_total, actual["B2"].defects), (1, 0))

    def test_finished_batch_without_qc_or_sensor_still_has_row(self):
        start = datetime(2026, 11, 2, tzinfo=timezone.utc)
        end = start + timedelta(minutes=1)
        mes = self.spark.createDataFrame([
            (end, 1, "EMPTY", "L3", "WATER_500ML", start, end,
             [{"material": "CAP", "lot_id": "CAP-EMPTY"}]),
        ], MES_SCHEMA)
        qc = self.spark.createDataFrame([], QC_SCHEMA)
        sensors = self.spark.createDataFrame([], SENSOR_SCHEMA)
        rows = trace_rows(mes, qc, sensors).collect()
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0].lots, {"CAP": "CAP-EMPTY"})
        self.assertEqual((rows[0].bottles_total, rows[0].defects, rows[0].defect_rate), (0, 0, 0.0))
        self.assertIsNone(rows[0].vibration_avg)
        self.assertIsNone(rows[0].worst_machine)

    def test_open_batch_does_not_create_trace(self):
        start = datetime(2026, 11, 2, tzinfo=timezone.utc)
        mes = self.spark.createDataFrame([
            (start, 1, "OPEN", "L3", "WATER_500ML", start, None,
             [{"material": "CAP", "lot_id": "CAP-OPEN"}]),
        ], MES_SCHEMA)
        qc = self.spark.createDataFrame([], QC_SCHEMA)
        sensors = self.spark.createDataFrame([], SENSOR_SCHEMA)
        self.assertEqual(trace_rows(mes, qc, sensors).count(), 0)


if __name__ == "__main__":
    unittest.main()