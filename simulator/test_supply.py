import unittest
from datetime import datetime, timedelta

from simulator.supply import inventory_event, plan_event
from simulator.supply_fixture import DAILY_BOTTLES, fixture


class SupplyPluginTest(unittest.TestCase):
    now = datetime.fromisoformat("2026-10-30T00:00:00+07:00")

    def test_snapshot_receipt_already_included(self):
        topic, key, event = inventory_event(self.now, 1, "CAP", qty_on_hand=15000, qty_received=5000)
        self.assertEqual((topic, key), ("erp-inventory", "CAP"))
        self.assertEqual(event["qty_on_hand"], 15000)
        self.assertEqual(event["qty_received"], 5000)

    def test_inventory_invalid_quantities(self):
        for value in [-1, float("nan"), float("inf"), True]:
            with self.subTest(value=value), self.assertRaises(ValueError):
                inventory_event(self.now, 1, "CAP", qty_on_hand=value)

    def test_aware_clock_required(self):
        with self.assertRaises(ValueError):
            inventory_event(self.now.replace(tzinfo=None), 1, "CAP", qty_on_hand=1)

    def test_plan_replacement_and_cancellation(self):
        topic, key, event = plan_event(self.now, 2, self.now.date(), "A", "L1", "WATER_500ML", 0)
        self.assertEqual((topic, key, event["target_bottles"]), ("production-plan", "L1", 0))

    def test_invalid_plan(self):
        for shift, line, target in [("D", "L1", 1), ("A", "L4", 1), ("A", "L1", -1), ("A", "L1", 1.5)]:
            with self.subTest(shift=shift, line=line, target=target), self.assertRaises(ValueError):
                plan_event(self.now, 1, self.now.date(), shift, line, "WATER_500ML", target)

    def test_invalid_sequence(self):
        for value in [0, -1, True, 1.5]:
            with self.subTest(value=value), self.assertRaises(ValueError):
                inventory_event(self.now, value, "CAP", qty_on_hand=1)

    def test_fixture_replay_identical(self):
        self.assertEqual(fixture(self.now), fixture(self.now))

    def test_fixture_fields_keys_and_sequences(self):
        events = fixture(self.now, seq_start=100)
        self.assertEqual([r["value"]["seq_no"] for r in events], list(range(100, 125)))
        for row in events:
            self.assertIsNotNone(datetime.fromisoformat(row["value"]["ts"]).utcoffset())
            key_field = {"erp-inventory": "material", "production-plan": "line", "sensor-readings": "machine_id"}
            self.assertEqual(row["key"], row["value"][key_field[row["topic"]]])

    def test_seven_day_history_known_ma7(self):
        events = [r for r in fixture(self.now) if r["topic"] == "sensor-readings"]
        actual = [events[i+1]["value"]["bottle_count"]-events[i]["value"]["bottle_count"]
                  for i in range(0, 14, 2)]
        self.assertEqual(actual, list(DAILY_BOTTLES))
        self.assertEqual(sum(actual)/7, 1100)

    def test_scenarios(self):
        self.assertEqual(fixture(self.now, "plan-change")[-1]["value"]["target_bottles"], 15000)
        receipt = fixture(self.now, "receipt")[-1]["value"]
        self.assertEqual((receipt["qty_on_hand"], receipt["qty_received"]), (15000, 5000))
        self.assertEqual([r["value"]["bottle_count"] for r in fixture(self.now, "reset")[-4:]],
                         [7700, 7800, 0, 50])
        late = fixture(self.now, "late")
        self.assertLess(late[-1]["value"]["ts"], late[-2]["value"]["ts"])

    def test_fixture_midnight_required(self):
        with self.assertRaises(ValueError):
            fixture(self.now+timedelta(hours=1))


if __name__ == "__main__":
    unittest.main()
