import tempfile
import unittest
from pathlib import Path

from common.supply_state import EventJournal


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


if __name__ == "__main__":
    unittest.main()
