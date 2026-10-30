"""Single-driver SQLite event journal for the bounded local supply demo.

The journal lives beside Spark offsets. Replays replace nothing: conflicting
payloads for an existing producer identity fail. Computation/sinks can retry after
the journal commits, so a crash between tables does not add consumption twice.
"""
import json
import hashlib
import sqlite3
from datetime import date, datetime, time, timedelta
from math import isfinite
from pathlib import Path

from common.supply_model import PLANT_TZ, SHIFT_HOURS, event_time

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
        self.connection.execute("CREATE INDEX IF NOT EXISTS event_time_idx ON events(ts)")
        self.connection.execute("CREATE INDEX IF NOT EXISTS producer_time_idx ON events(topic, producer_key, ts, seq)")
        self.connection.execute("""CREATE TABLE IF NOT EXISTS last_batch (
            singleton INTEGER PRIMARY KEY CHECK(singleton=1),
            batch_id INTEGER, digest TEXT, count INTEGER)""")
        self.connection.execute("CREATE TABLE IF NOT EXISTS journal_clock (singleton INTEGER PRIMARY KEY, ts REAL)")

    def close(self):
        self.connection.close()

    def ingest(self, events, batch_id=None):
        """Atomically accept, compact and cap state; remember the last Spark batch.

        A retry after sink failure/pruning must verify the same input without
        reintroducing expired events. Spark retries only its last uncommitted batch.
        """
        inserted = duplicates = 0
        digest, count = 0, 0
        with self.connection:
            max_ts = self._clock()
            receipt = self.connection.execute("SELECT batch_id, digest, count FROM last_batch").fetchone()
            replay = batch_id is not None and receipt is not None and batch_id == receipt[0]
            if batch_id is not None and receipt is not None and batch_id < receipt[0]:
                raise ValueError("checkpoint batch is older than journal; restore matching checkpoints")
            for topic, key, value in events:
                if topic not in TOPIC_KEY or value.get(TOPIC_KEY[topic]) != key:
                    raise ValueError("Kafka key does not match topic contract")
                seq = value["seq_no"]
                if isinstance(seq, bool) or not isinstance(seq, int) or not 1 <= seq < 2**63:
                    raise ValueError("invalid producer sequence")
                ts = event_time(value).timestamp()
                validate_event(topic, value)
                payload = json.dumps(value, sort_keys=True, allow_nan=False)
                # A Spark retry may visit partitions in another order. Hash the
                # multiset (including multiplicity), not iterator traversal order.
                encoded = json.dumps([topic, key, payload], separators=(",", ":")).encode()
                digest = (digest+int.from_bytes(hashlib.sha256(encoded).digest(), "big")) % (1 << 256)
                count += 1
                if replay:
                    continue
                if topic == "sensor-readings" and key != value["line"]+"-LABELER":
                    continue
                identity = (topic, key, seq)
                old = self.connection.execute("SELECT payload FROM events WHERE topic=? AND producer_key=? AND seq=?",
                                              identity).fetchone()
                if old:
                    if old[0] != payload:
                        raise ValueError("conflicting payload for existing producer identity")
                    duplicates += 1
                    continue
                # Publication time does not determine a plan's period of validity.
                valid_until = ts
                if topic == "production-plan":
                    valid_until = (datetime.combine(date.fromisoformat(value["shift_date"]),
                        time(SHIFT_HOURS[value["shift"]]), PLANT_TZ)+timedelta(hours=8)).timestamp()
                if max_ts is not None and valid_until < max_ts-8*86400:
                    raise ValueError("event older than supply's eight-day correction horizon")
                self.connection.execute("INSERT INTO events VALUES (?, ?, ?, ?, ?)", (*identity, ts, payload))
                inserted += 1
            if replay:
                if (f"{digest:064x}", count) != receipt[1:]:
                    raise ValueError("conflicting input for previously accepted Spark batch")
                return 0, count
            newest = self.connection.execute("SELECT MAX(ts) FROM events").fetchone()[0]
            if max_ts is not None:
                newest = max_ts if newest is None else max(max_ts, newest)
            if newest is not None:
                self._prune(newest-8*86400)
            total = self.connection.execute("SELECT COUNT(*) FROM events").fetchone()[0]
            if total > self.max_events:
                raise ValueError("supply journal limit exceeded; batch rolled back")
            if newest is not None:
                self.connection.execute("INSERT OR REPLACE INTO journal_clock VALUES (1, ?)", (newest,))
            if batch_id is not None:
                self.connection.execute("INSERT OR REPLACE INTO last_batch VALUES (1, ?, ?, ?)",
                                        (batch_id, f"{digest:064x}", count))
        return inserted, duplicates

    def read(self):
        return [(topic, json.loads(payload)) for topic, payload in self.connection.execute(
            "SELECT topic, payload FROM events ORDER BY ts, seq")]

    def current_inventory(self):
        return [json.loads(payload) for payload, in self.connection.execute("""
            SELECT e.payload FROM events e WHERE e.topic='erp-inventory' AND NOT EXISTS (
              SELECT 1 FROM events n WHERE n.topic=e.topic AND n.producer_key=e.producer_key
              AND (n.ts>e.ts OR (n.ts=e.ts AND n.seq>e.seq)))""")]

    def as_of(self):
        ts = self._clock()
        return None if ts is None else datetime.fromtimestamp(ts, PLANT_TZ)

    def _clock(self):
        # Compaction must never move the event clock backwards, even if a late
        # publication advances time but its expired shift is immediately removed.
        return self.connection.execute("""SELECT MAX(ts) FROM (
            SELECT MAX(ts) AS ts FROM events UNION ALL SELECT ts FROM journal_clock)""").fetchone()[0]

    def export_history(self, path):
        """Stream to a shared Spark input file, without collecting history in RAM."""
        path = Path(path)
        temporary = path.with_suffix(".tmp")
        with temporary.open("w", encoding="utf-8") as output:
            for topic, payload in self.connection.execute(
                    "SELECT topic, payload FROM events WHERE topic != 'erp-inventory'"):
                output.write(json.dumps([topic, payload])+"\n")
        temporary.replace(path)
        return str(path.resolve())

    def prune(self, as_of):
        """Retain valid plans, eight days and one boundary/snapshot per producer."""
        cutoff = (as_of-timedelta(days=8)).timestamp()
        with self.connection:
            self._prune(cutoff)

    def _prune(self, cutoff):
        # Plans are small; inspect their shift validity, never their publication age.
        expired = []
        for key, seq, payload in self.connection.execute(
                "SELECT producer_key, seq, payload FROM events WHERE topic='production-plan'"):
            value = json.loads(payload)
            end = datetime.combine(date.fromisoformat(value["shift_date"]),
                                   time(SHIFT_HOURS[value["shift"]]), PLANT_TZ)+timedelta(hours=8)
            if end.timestamp() < cutoff:
                expired.append((key, seq))
        self.connection.executemany("DELETE FROM events WHERE topic='production-plan' AND producer_key=? AND seq=?",
                                    expired)
        self.connection.execute("""DELETE FROM events AS e WHERE e.ts < ?
                AND e.topic != 'production-plan' AND EXISTS (
                    SELECT 1 FROM events AS n WHERE n.topic=e.topic AND n.producer_key=e.producer_key
                    AND n.ts <= ? AND (n.ts>e.ts OR (n.ts=e.ts AND n.seq>e.seq)))""", (cutoff, cutoff))
