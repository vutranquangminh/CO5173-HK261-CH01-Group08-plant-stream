import json
import unittest
from datetime import datetime, timedelta
from pathlib import Path

from common.material_forecast import forecast_rows
from common.supply_model import inventory_rows
from simulator.supply_fixture import fixture


class DemoSupplyTest(unittest.TestCase):
    def test_next_day_fixture_revises_history_without_identity_or_count_overlap(self):
        first = datetime.fromisoformat("2026-10-30T00:00:00+07:00")
        second = first+timedelta(days=1)
        events = [*fixture(first, seq_start=first.date().toordinal()*1000+1),
                  *fixture(second, seq_start=second.date().toordinal()*1000+1)]
        inventory = [e["value"] for e in events if e["topic"] == "erp-inventory"]
        plans = [e["value"] for e in events if e["topic"] == "production-plan"]
        sensors = [e["value"] for e in events if e["topic"] == "sensor-readings"]
        bom = json.loads((Path(__file__).resolve().parents[1]/"simulator"/"bom.json").read_text())
        rows, alerts = inventory_rows(inventory, plans, sensors, bom, second)
        self.assertTrue(all(r["qty_on_hand"] == 10000 and r["demand_next_8h"] == 12000 for r in rows))
        self.assertTrue(all(r["value"] == 2000 for r in alerts))
        forecasts = forecast_rows(rows, sensors, plans, bom, second)
        self.assertEqual(len(forecasts), 9)
        self.assertTrue(all(r["forecast_qty"] == 1100 for r in forecasts))


if __name__ == "__main__":
    unittest.main()
