import json
import unittest
from collections import defaultdict
from datetime import datetime
from pathlib import Path

from common.material_forecast import forecast_rows
from common.supply_compute import combine_usage, line_usage
from common.supply_model import inventory_rows, latest
from simulator.supply_fixture import fixture


class SupplyComputeTest(unittest.TestCase):
    def test_given_multiline_history_when_partitioned_then_results_match_reference(self):
        now = datetime.fromisoformat("2026-10-30T00:00:00+07:00")
        bom = json.loads((Path(__file__).resolve().parents[2]/"simulator"/"bom.json").read_text())
        for scenario in ("shortage", "receipt", "reset", "late", "plan-change"):
            with self.subTest(scenario=scenario):
                records = fixture(now, scenario)
                records += [{"topic": r["topic"], "value": dict(r["value"], line="L2",
                             **({"machine_id": "L2-LABELER"} if r["topic"] == "sensor-readings" else {}))}
                            for r in list(records) if r["topic"] != "erp-inventory"]
                as_of = max(datetime.fromisoformat(r["value"]["ts"]) for r in records)
                inv = [r["value"] for r in records if r["topic"] == "erp-inventory"]
                plans = [r["value"] for r in records if r["topic"] == "production-plan"]
                sensors = [r["value"] for r in records if r["topic"] == "sensor-readings"]
                expected, alerts = inventory_rows(inv, plans, sensors, bom, as_of)
                grouped = defaultdict(list)
                for r in records:
                    if r["topic"] != "erp-inventory":
                        grouped[r["value"]["line"]].append((r["topic"], r["value"]))
                snapshots = latest(inv, lambda s: s["material"])
                parts = [line_usage(g, snapshots, bom, as_of, True) for g in grouped.items()]
                actual = combine_usage(parts, list(snapshots.values()), as_of, True)
                self.assertEqual(actual, (expected, alerts, forecast_rows(expected, sensors, plans, bom, as_of)))


if __name__ == "__main__":
    unittest.main()
