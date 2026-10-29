"""Single-driver SQLite event journal for the bounded local supply demo.

The journal lives beside Spark offsets. Replays replace nothing: conflicting
payloads for an existing producer identity fail. Computation/sinks can retry after
the journal commits, so a crash between tables does not add consumption twice.
"""
import json
import sqlite3
from datetime import timedelta
from math import isfinite
from pathlib import Path

from common.supply_model import event_time

TOPIC_KEY = {"erp-inventory": "material", "production-plan": "line", "sensor-readings": "machine_id"}


def validate_event(topic, value):
    quantities = {"erp-inventory": ["qty_on_hand", "qty_received", "reorder_point"],
                  "production-plan": ["target_bottles"], "sensor-readings": ["bottle_count"]}
    for field in quantities[topic]:
        number = value[field]
        if isinstance(number, bool) or not isinstance(number, (int, float)) or not isfinite(number) or number < 0:
            raise ValueError(f"invalid {field}")
    if topic == "erp-inventory":
        lead = value["lead_time_days"]
        if isinstance(lead, bool) or not isinstance(lead, int) or not 0 <= lead <= 2**31-1:
            raise ValueError("invalid lead_time_days")
    elif topic == "production-plan":
        from datetime import date
        date.fromisoformat(value["shift_date"])
        if value["shift"] not in {"A", "B", "C"} or not value["product"]:
            raise ValueError("invalid plan")
        if not isinstance(value["target_bottles"], int):
            raise ValueError("target_bottles must be an integer")
    if topic != "erp-inventory" and value["line"] not in {"L1", "L2", "L3"}:
        raise ValueError("invalid production line")


class EventJournal:
    def __init__(self, path, max_events=2500000):
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        self.connection = sqlite3.connect(path, check_same_thread=False)
        self.max_events = max_events
        self.connection.execute("PRAGMA journal_mode=WAL")
        self.connection.execute("""CREATE TABLE IF NOT EXISTS events (
            topic TEXT, producer_key TEXT, seq INTEGER, ts REAL, payload TEXT,
            PRIMARY KEY(topic, producer_key, seq))""")

    def close(self):
        self.connection.close()

    def ingest(self, events):
        inserted = duplicates = 0
        with self.connection:
            max_ts = self.connection.execute("SELECT MAX(ts) FROM events").fetchone()[0]
            for topic, key, value in events:
                if topic not in TOPIC_KEY or value.get(TOPIC_KEY[topic]) != key:
                    raise ValueError("Kafka key does not match topic contract")
                seq = value["seq_no"]
                if isinstance(seq, bool) or not isinstance(seq, int) or not 1 <= seq < 2**63:
                    raise ValueError("invalid producer sequence")
                ts = event_time(value).timestamp()
                validate_event(topic, value)
                if max_ts is not None and ts < max_ts-8*86400:
                    raise ValueError("event older than supply's eight-day correction horizon")
                if topic == "sensor-readings" and key != value["line"]+"-LABELER":
                    continue
                payload = json.dumps(value, sort_keys=True, allow_nan=False)
                identity = (topic, key, seq)
                old = self.connection.execute("SELECT payload FROM events WHERE topic=? AND producer_key=? AND seq=?",
                                              identity).fetchone()
                if old:
                    if old[0] != payload:
                        raise ValueError("conflicting payload for existing producer identity")
                    duplicates += 1
                    continue
                self.connection.execute("INSERT INTO events VALUES (?, ?, ?, ?, ?)", (*identity, ts, payload))
                inserted += 1
            total = self.connection.execute("SELECT COUNT(*) FROM events").fetchone()[0]
            if total > self.max_events:
                raise ValueError("supply journal limit exceeded; batch rolled back")
        return inserted, duplicates

    def read(self):
        return [(topic, json.loads(payload)) for topic, payload in self.connection.execute(
            "SELECT topic, payload FROM events ORDER BY ts, seq")]

    def prune(self, as_of):
        """Keep eight days of sensors/plans and latest inventory before the cutoff.

        Called only AFTER all sink writes. Data older than this event-time boundary
        is not supported for correction. State size remains explicitly capped.
        """
        cutoff = (as_of-timedelta(days=8)).timestamp()
        with self.connection:
            self.connection.execute("""DELETE FROM events AS e WHERE e.ts < ? AND (
                e.topic != 'erp-inventory' OR EXISTS (
                    SELECT 1 FROM events AS n WHERE n.topic=e.topic AND n.producer_key=e.producer_key
                    AND (n.ts>e.ts OR (n.ts=e.ts AND n.seq>e.seq))))""", (cutoff,))
