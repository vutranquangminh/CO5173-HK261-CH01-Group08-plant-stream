import tempfile
import unittest
from datetime import datetime, timedelta
from pathlib import Path

from common.supply_state import EventJournal
from common.supply_model import inventory_rows


class EventJournalTest(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.path = Path(self.directory.name)/"journal.sqlite"
        self.journal = EventJournal(self.path, max_events=3)

    def tearDown(self):
        self.journal.close()
        self.directory.cleanup()

    def event(self, seq=1, stock=10000):
        return "erp-inventory", "CAP", {"ts": "2026-10-30T00:00:00+07:00", "seq_no": seq,
                                         "material": "CAP", "qty_on_hand": stock, "qty_received": 0.0,
                                         "reorder_point": 2000.0, "lead_time_days": 2}

    def test_replay_and_restart(self):
        self.assertEqual(self.journal.ingest([self.event()]), (1, 0))
        self.journal.close()
        self.journal = EventJournal(self.path)
        self.assertEqual(self.journal.ingest([self.event()]), (0, 1))
        self.assertEqual(len(self.journal.read()), 1)

    def test_identity_conflict_rolls_back_batch(self):
        self.journal.ingest([self.event()])
        with self.assertRaises(ValueError):
            self.journal.ingest([self.event(seq=2), self.event(stock=500)])
        self.assertEqual(len(self.journal.read()), 1)

    def test_size_cap_rolls_back_batch(self):
        with self.assertRaises(ValueError):
            self.journal.ingest([self.event(seq=i) for i in range(1, 5)])
        self.assertEqual(self.journal.read(), [])

    def test_key_validation(self):
        topic, _, value = self.event()
        with self.assertRaises(ValueError):
            self.journal.ingest([(topic, "LABEL", value)])

    def test_given_old_publication_when_pruning_then_active_and_future_plans_survive(self):
        now = datetime.fromisoformat(self.event()[2]["ts"])
        plans = [("production-plan", "L1", {"ts": (now-timedelta(days=30)).isoformat(),
                  "seq_no": i+1, "shift_date": (now+timedelta(days=i)).date().isoformat(),
                  "shift": "A", "line": "L1", "product": "WATER", "target_bottles": 12000})
                 for i in (0, 1)]
        self.journal.ingest([self.event()])
        self.journal.ingest(plans)
        self.journal.prune(now)
        self.assertEqual(self.journal.ingest(plans), (0, 2))
        self.assertEqual(len([v for t, v in self.journal.read() if t == "production-plan"]), 2)
        retained = [v for t, v in self.journal.read() if t == "production-plan"]
        bom = {"WATER": {"CAP": {"qty_per_bottle": 1, "unit": "piece"}}}
        self.assertEqual(inventory_rows([self.event()[2]], retained, [], bom, now)[0][0]["demand_next_8h"], 12000)

    def test_given_expired_capacity_when_ingesting_future_batch_then_compaction_allows_progress(self):
        self.journal.ingest([self.event(seq=i) for i in (1, 2, 3)])
        topic, key, value = self.event(seq=4)
        value["ts"] = "2026-11-08T00:00:00+07:00"
        self.assertEqual(self.journal.ingest([(topic, key, value)]), (1, 0))
        self.assertLessEqual(len(self.journal.read()), 3)
        self.assertEqual(max(v["seq_no"] for _, v in self.journal.read()), 4)

    def test_given_pruned_batch_when_sink_fails_and_restarts_then_same_batch_can_retry(self):
        topic, key, old = self.event()
        old["ts"] = "2026-09-01T00:00:00+07:00"
        batch = [(topic, key, old), self.event(seq=2), self.event(seq=3)]
        self.journal.ingest(batch, batch_id=0)
        self.journal.prune(datetime.fromisoformat("2026-11-08T00:00:00+07:00"))
        before = self.journal.read()
        self.journal.close()
        self.journal = EventJournal(self.path)
        self.assertEqual(self.journal.ingest(batch, batch_id=0), (0, 3))
        self.assertEqual(self.journal.read(), before)
        with self.assertRaisesRegex(ValueError, "conflicting input"):
            self.journal.ingest([self.event(stock=500)], batch_id=0)

    def test_given_unexpired_capacity_when_new_batch_fails_then_state_and_receipt_roll_back(self):
        self.journal.ingest([self.event()], batch_id=0)
        with self.assertRaisesRegex(ValueError, "limit exceeded"):
            self.journal.ingest([self.event(seq=i) for i in (2, 3, 4)], batch_id=1)
        self.assertEqual(len(self.journal.read()), 1)
        self.assertEqual(self.journal.ingest([self.event(seq=2)], batch_id=1), (1, 0))

    def test_given_expired_plan_published_now_when_compacting_then_clock_does_not_move_backwards(self):
        value = {"ts": "2026-10-30T00:00:00+07:00", "seq_no": 1, "shift_date": "2026-09-01",
                 "shift": "A", "line": "L1", "product": "WATER", "target_bottles": 12000}
        self.journal.ingest([("production-plan", "L1", value)], batch_id=0)
        self.assertEqual(self.journal.read(), [])
        self.assertEqual(self.journal.as_of(), datetime.fromisoformat(value["ts"]))
        self.journal.close()
        self.journal = EventJournal(self.path)
        self.assertEqual(self.journal.as_of(), datetime.fromisoformat(value["ts"]))


if __name__ == "__main__":
    unittest.main()
