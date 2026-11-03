"""QC and MES plugins sharing the caller's event clock and batch state.

Each tick emits ten inspected bottles per line. A batch lasts one minute; MES
updates use the same batch IDs as the QC events. The core simulator may call
``tick`` at its own cadence and publish each returned (topic, key, value).
"""
import random
from datetime import datetime

LINES = ("L1", "L2", "L3")
DEFECT_CODES = ("CAP", "LABEL", "FILL")
PRODUCT = "WATER_500ML"


class QualityGenerator:
    def __init__(self, seed: int = 8, bottles_per_second: int = 10, batch_seconds: int = 60):
        if bottles_per_second < 1 or batch_seconds < 1:
            raise ValueError("bottles_per_second and batch_seconds must be positive")
        self.rng = random.Random(seed)
        self.bottles_per_second = bottles_per_second
        self.batch_seconds = batch_seconds
        self.tick_number = 0
        self.qc_seq = 0
        self.mes_seq = 0
        self.last_ts = None
        self.active = {}

    def _mes(self, now: datetime, line: str, batch: dict, ending: bool) -> tuple:
        self.mes_seq += 1
        return "mes-batches", batch["batch_id"], {
            "ts": now.isoformat(timespec="milliseconds"), "seq_no": self.mes_seq,
            "batch_id": batch["batch_id"], "line": line, "product": PRODUCT,
            "start_ts": batch["start_ts"],
            "end_ts": now.isoformat(timespec="milliseconds") if ending else None,
            "lots": [
                {"material": "BOTTLE", "lot_id": f"BOTTLE-{batch['batch_id']}"},
                {"material": "CAP", "lot_id": f"CAP-{batch['batch_id']}"},
                {"material": "LABEL", "lot_id": f"LABEL-{batch['batch_id']}"},
            ],
        }

    def tick(self, now: datetime, scenario: str = "normal") -> list[tuple]:
        """Emit one second of MES and QC records, in MES-before-QC order."""
        if now.tzinfo is None or now.utcoffset() is None:
            raise ValueError("event time must include a UTC offset")
        if self.last_ts is not None and now <= self.last_ts:
            raise ValueError("event time must advance between ticks")
        if scenario not in ("normal", "rising-defects"):
            raise ValueError("unknown scenario")
        self.last_ts = now
        events = []
        for line in LINES:
            if self.tick_number % self.batch_seconds == 0:
                if line in self.active:
                    events.append(self._mes(now, line, self.active[line], ending=True))
                batch_id = f"{line}-{now.strftime('%Y%m%dT%H%M%S%f%z')}"
                self.active[line] = {"batch_id": batch_id, "start_ts": now.isoformat(timespec="milliseconds")}
                events.append(self._mes(now, line, self.active[line], ending=False))
            batch_id = self.active[line]["batch_id"]
            # During the second minute, L1 rises from 1% to 30% defective.
            rate = 0.01
            for bottle_index in range(self.bottles_per_second):
                self.qc_seq += 1
                # Force a visible spike for demos rather than relying on chance.
                spike = scenario == "rising-defects" and line == "L1" and self.tick_number >= 60
                defective = bottle_index < max(1, self.bottles_per_second * 3 // 10) if spike else self.rng.random() < rate
                result = self.rng.choice(DEFECT_CODES) if defective else "OK"
                events.append(("qc-results", line, {
                    "ts": now.isoformat(timespec="milliseconds"), "line": line,
                    "seq_no": self.qc_seq,
                    "bottle_id": f"{line}-{self.qc_seq}", "batch_id": batch_id,
                    "result": result, "score": 0.25 if result != "OK" else 0.99,
                }))
        self.tick_number += 1
        return events