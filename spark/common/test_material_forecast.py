import unittest
from datetime import datetime, timedelta

from common.material_forecast import forecast_rows, reorder_date


class MaterialForecastTest(unittest.TestCase):
    now = datetime.fromisoformat("2026-10-30T00:00:00+07:00")
    bom = {"WATER": {"CAP": {"qty_per_bottle": 1.0, "unit": "piece"}}}
    stock = [{"material": "CAP", "qty_on_hand": 10000.0, "reorder_point": 2000.0, "lead_time_days": 2}]

    def history(self, counts=(1000, 1100, 1200, 1000, 1300, 1100, 1000)):
        sensors, plans = [], []
        counter = 0
        for index, count in enumerate(counts):
            start = self.now-timedelta(days=7-index)
            plans.append({"ts": start.isoformat(), "seq_no": index+1, "shift_date": start.date().isoformat(),
                          "shift": "A", "line": "L1", "product": "WATER", "target_bottles": count})
            for ts, value in [(start, counter), (start+timedelta(days=1), counter+count)]:
                sensors.append({"ts": ts.isoformat(), "seq_no": len(sensors)+1, "line": "L1",
                                "machine_id": "L1-LABELER", "bottle_count": value})
            counter += count
        return sensors, plans

    def test_known_mean_and_three_dates(self):
        sensors, plans = self.history()
        rows = forecast_rows(self.stock, sensors, plans, self.bom, self.now)
        self.assertEqual([r["forecast_qty"] for r in rows], [1100.0]*3)
        self.assertEqual([r["forecast_date"] for r in rows],
                         [self.now.date()+timedelta(days=i) for i in (1, 2, 3)])
        self.assertEqual(rows[0]["reorder_date"], self.now.date()+timedelta(days=5))

    def test_given_missing_day_when_forecasting_then_quantities_and_reorder_are_unknown(self):
        sensors, plans = self.history()
        rows = forecast_rows(self.stock, sensors[2:], plans, self.bom, self.now)
        self.assertEqual(len(rows), 3)
        self.assertTrue(all(r["forecast_qty"] is None and r["reorder_date"] is None for r in rows))

    def test_observed_zero_day_is_valid(self):
        sensors, plans = self.history((0, 0, 0, 0, 0, 0, 0))
        rows = forecast_rows(self.stock, sensors, plans, self.bom, self.now)
        self.assertEqual(rows[0]["ma7_daily"], 0)
        self.assertIsNone(rows[0]["reorder_date"])

    def test_missing_line_not_zero(self):
        sensors, plans = self.history()
        plans.append(dict(plans[0], line="L2"))
        self.assertIsNone(forecast_rows(self.stock, sensors, plans, self.bom, self.now)[0]["ma7_daily"])

    def test_reorder_zero_stock(self):
        self.assertEqual(reorder_date(0, 1100, 2000, 2, self.now.date()), self.now.date())

    def test_zero_consumption_below_reserve(self):
        self.assertEqual(reorder_date(0, 0, 2000, 2, self.now.date()), self.now.date())

    def test_lead_time_rounds_earlier(self):
        self.assertEqual(reorder_date(5300, 1000, 2000, 2, self.now.date()), self.now.date()+timedelta(days=1))

    def test_unknown_stock(self):
        self.assertIsNone(reorder_date(None, 1000, 2000, 2, self.now.date()))

    def test_replay_identical(self):
        sensors, plans = self.history()
        once = forecast_rows(self.stock, sensors, plans, self.bom, self.now)
        self.assertEqual(once, forecast_rows(self.stock, sensors+sensors, plans+plans, self.bom, self.now))

    def test_late_product_correction_recomputes_history(self):
        sensors, plans = self.history()
        bom = dict(self.bom, OTHER={"CAP": {"qty_per_bottle": 2.0, "unit": "piece"}})
        corrected = dict(plans[0], ts=self.now.isoformat(), seq_no=99, product="OTHER")
        mean = forecast_rows(self.stock, sensors, plans+[corrected], bom, self.now)[0]["ma7_daily"]
        self.assertAlmostEqual(mean, 8700/7)

    def test_given_constant_rate_when_forecasting_then_all_86400_seconds_are_counted(self):
        sensors, plans = self.history((86400,)*7)
        # Explicitly observe the last second, so excluding it cannot pass unnoticed.
        for day in range(7):
            start = self.now-timedelta(days=7-day)
            sensors.append(dict(sensors[0], ts=(start+timedelta(seconds=86399)).isoformat(),
                                seq_no=100+day, bottle_count=86400*day+86399))
        self.assertEqual(forecast_rows(self.stock, sensors, plans, self.bom, self.now)[0]["ma7_daily"], 86400)

    def test_given_jittered_bracketing_samples_when_forecasting_then_full_day_is_interpolated(self):
        start = self.now-timedelta(days=7)
        sensors, plans = [], []
        for day in range(-1, 9):
            midnight = start+timedelta(days=day)
            for shift in "ABC":
                plans.append({"ts": (start-timedelta(days=2)).isoformat(), "seq_no": len(plans)+1,
                              "shift_date": midnight.date().isoformat(), "shift": shift,
                              "line": "L1", "product": "WATER", "target_bottles": 28800})
            if 0 <= day <= 7:
                for offset in (-0.75, 0.25):
                    ts = midnight+timedelta(seconds=offset)
                    sensors.append({"ts": ts.isoformat(), "seq_no": len(sensors)+1, "line": "L1",
                                    "machine_id": "L1-LABELER", "bottle_count": 100000+day*86400+offset})
        rows = forecast_rows(self.stock, sensors, plans, self.bom, self.now+timedelta(seconds=1))
        self.assertEqual(rows[0]["ma7_daily"], 86400)

    def test_given_last_boundary_unobserved_when_forecasting_then_no_extrapolation(self):
        sensors, plans = self.history()
        self.assertIsNone(forecast_rows(self.stock, sensors[:-1], plans, self.bom, self.now)[0]["ma7_daily"])


if __name__ == "__main__":
    unittest.main()
