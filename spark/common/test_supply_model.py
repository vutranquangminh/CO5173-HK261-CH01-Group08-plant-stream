import unittest
from datetime import datetime, timedelta

from common.supply_model import consumption, counter_segments, demand_next_8h, inventory_rows, validate_bom


class SupplyModelTest(unittest.TestCase):
    now = datetime.fromisoformat("2026-10-30T00:00:00+07:00")
    bom = {"WATER": {"CAP": {"qty_per_bottle": 1.0, "unit": "piece"}}}

    def stock(self, qty=10000, received=0, ts=None, seq=1):
        return {"ts": (ts or self.now).isoformat(), "seq_no": seq, "material": "CAP",
                "qty_on_hand": qty, "qty_received": received, "reorder_point": 2000, "lead_time_days": 2}

    def plan(self, target=12000, shift="A", line="L1", seq=2, ts=None):
        return {"ts": (ts or self.now).isoformat(), "seq_no": seq, "shift_date": self.now.date().isoformat(),
                "shift": shift, "line": line, "product": "WATER", "target_bottles": target}

    def sensor(self, seconds, count, seq, machine="L1-LABELER"):
        return {"ts": (self.now+timedelta(seconds=seconds)).isoformat(), "seq_no": seq,
                "line": "L1", "machine_id": machine, "bottle_count": count}

    def test_shortage_2000(self):
        rows, alerts = inventory_rows([self.stock()], [self.plan()], [], self.bom, self.now)
        self.assertEqual(rows[0]["qty_on_hand"], 10000)
        self.assertEqual(rows[0]["demand_next_8h"], 12000)
        self.assertAlmostEqual(rows[0]["hours_left"], 20/3)
        self.assertEqual(alerts[0]["value"], 2000)

    def test_receipt_not_added_twice(self):
        rows, alerts = inventory_rows([self.stock(15000, received=5000)], [self.plan()], [], self.bom, self.now)
        self.assertEqual(rows[0]["qty_on_hand"], 15000)
        self.assertEqual((alerts[0]["kind"], alerts[0]["severity"], alerts[0]["value"]),
                         ("MATERIAL_SHORTAGE", "INFO", 0))

    def test_older_snapshot_arrives_last(self):
        snapshots = [self.stock(), self.stock(1, ts=self.now-timedelta(seconds=1), seq=99)]
        rows, _ = inventory_rows(snapshots, [], [], self.bom, self.now)
        self.assertEqual(rows[0]["qty_on_hand"], 10000)

    def test_tie_uses_sequence(self):
        rows, _ = inventory_rows([self.stock(), self.stock(15000, seq=2)], [], [], self.bom, self.now)
        self.assertEqual(rows[0]["qty_on_hand"], 15000)

    def test_plan_replacement_zero_cancels(self):
        self.assertEqual(demand_next_8h([self.plan(), self.plan(0, seq=3)], self.bom, self.now), {"CAP": 0})

    def test_all_lines_and_next_shift(self):
        plans = [self.plan(), self.plan(line="L2"), self.plan(target=8000, shift="B", seq=3)]
        self.assertEqual(demand_next_8h(plans, self.bom, self.now+timedelta(hours=4))["CAP"], 16000)

    def test_future_plan_publication_not_visible(self):
        self.assertEqual(demand_next_8h([self.plan(ts=self.now+timedelta(seconds=1))], self.bom, self.now), {})

    def test_deduplicate_and_representative_only(self):
        sensors = [self.sensor(0, 0, 1), self.sensor(60, 100, 2), self.sensor(60, 100, 2),
                   self.sensor(0, 0, 1, "L1-FILLER"), self.sensor(60, 100, 2, "L1-FILLER")]
        segments = counter_segments(sensors)
        self.assertEqual(len(segments), 1)
        self.assertEqual(consumption(segments, [self.plan()], self.bom, self.now,
                                     self.now+timedelta(seconds=60)), {"CAP": 100})

    def test_counter_reset(self):
        sensors = [self.sensor(0, 1000, 1), self.sensor(10, 1100, 2),
                   self.sensor(20, 0, 3), self.sensor(30, 50, 4)]
        self.assertEqual(sum(s[3] for s in counter_segments(sensors)), 150)

    def test_counter_point_revision_uses_latest_sequence(self):
        sensors = [self.sensor(0, 0, 1), self.sensor(10, 100, 2), self.sensor(10, 120, 3)]
        self.assertEqual(sum(s[3] for s in counter_segments(sensors)), 120)

    def test_snapshot_boundary_ambiguous_is_unknown(self):
        sensors = [self.sensor(0, 0, 1), self.sensor(60, 100, 2)]
        rows, alerts = inventory_rows([self.stock(ts=self.now+timedelta(seconds=30))], [self.plan()],
                                      sensors, self.bom, self.now+timedelta(seconds=60))
        self.assertIsNone(rows[0]["qty_on_hand"])
        self.assertEqual(alerts, [])

    def test_snapshot_includes_previous_production(self):
        sensors = [self.sensor(0, 0, 1), self.sensor(30, 100, 2), self.sensor(60, 150, 3)]
        rows, _ = inventory_rows([self.stock(9900, ts=self.now+timedelta(seconds=30))], [self.plan()],
                                 sensors, self.bom, self.now+timedelta(seconds=60))
        self.assertEqual(rows[0]["qty_on_hand"], 9850)

    def test_missing_product_not_invented(self):
        self.assertIsNone(consumption(counter_segments([self.sensor(0, 0, 1), self.sensor(10, 100, 2)]), [],
                                      self.bom, self.now, self.now+timedelta(seconds=10)))

    def test_invalid_bom(self):
        with self.assertRaises(ValueError):
            validate_bom({"WATER": {"CAP": {"qty_per_bottle": -1, "unit": "piece"}}})

    def test_missing_telemetry_is_not_zero_consumption(self):
        rows, alerts = inventory_rows([self.stock()], [self.plan()], [], self.bom,
                                      self.now+timedelta(minutes=1))
        self.assertIsNone(rows[0]["qty_on_hand"])
        self.assertEqual(alerts, [])

    def test_zero_demand_unknown_coverage(self):
        rows, _ = inventory_rows([self.stock()], [], [], self.bom, self.now)
        self.assertIsNone(rows[0]["hours_left"])

    def test_given_reset_across_day_boundary_when_interpolating_then_usage_is_unknown(self):
        for count in (0, 1):
            with self.subTest(count=count):
                sensors = [self.sensor(-0.75, 100, 1), self.sensor(0.25, count, 2)]
                self.assertIsNone(consumption(counter_segments(sensors), [self.plan()], self.bom,
                                             self.now, self.now+timedelta(seconds=0.25), boundary_tolerance_seconds=2))

    def test_given_product_change_at_midnight_when_interpolating_then_usage_is_unknown(self):
        previous = dict(self.plan(), shift_date=(self.now-timedelta(days=1)).date().isoformat(),
                        shift="C", product="OTHER")
        bom = dict(self.bom, OTHER={"CAP": {"qty_per_bottle": 2, "unit": "piece"}})
        sensors = [self.sensor(-0.75, 100, 1), self.sensor(0.25, 101, 2)]
        self.assertIsNone(consumption(counter_segments(sensors), [previous, self.plan()], bom,
                                     self.now, self.now+timedelta(seconds=0.25), boundary_tolerance_seconds=2))

    def test_given_increment_ending_at_shift_change_when_attributing_then_previous_product_is_used(self):
        bom = dict(self.bom, OTHER={"CAP": {"qty_per_bottle": 2, "unit": "piece"}})
        plans = [self.plan(), dict(self.plan(shift="B", seq=3), product="OTHER")]
        sensors = [self.sensor(28799, 100, 1), self.sensor(28800, 101, 2)]
        self.assertEqual(consumption(counter_segments(sensors), plans, bom,
                                     self.now+timedelta(seconds=28799), self.now+timedelta(hours=8)), {"CAP": 1})


if __name__ == "__main__":
    unittest.main()
