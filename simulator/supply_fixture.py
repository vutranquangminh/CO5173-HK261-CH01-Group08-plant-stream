"""Finite, deterministic replay adapter until the shared simulator core is available."""
import argparse
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

from simulator.supply import inventory_event, plan_event

PLANT_TZ = timezone(timedelta(hours=7))
DAILY_BOTTLES = (1000, 1100, 1200, 1000, 1300, 1100, 1000)


def fixture(anchor: datetime, scenario: str = "shortage", seq_start: int = 1) -> list[dict]:
    """Export envelopes for transport; only envelope.value is sent as Kafka value.

    Seven complete fixture days are represented by boundary LABELER counters. This
    is controlled synthetic history, not Azure PdM data or proof of sensor completeness.
    """
    if anchor.tzinfo is None or anchor.utcoffset() is None:
        raise ValueError("anchor must include an offset")
    if anchor.astimezone(PLANT_TZ).time().isoformat() != "00:00:00":
        raise ValueError("fixture anchor must be midnight in Asia/Ho_Chi_Minh")
    if scenario not in {"shortage", "receipt", "reset", "late", "plan-change"}:
        raise ValueError("unknown scenario")
    records = []
    seq = seq_start

    def add(record):
        nonlocal seq
        topic, key, value = record
        records.append({"topic": topic, "key": key, "value": value})
        seq += 1

    counter = 0
    for day, count in enumerate(DAILY_BOTTLES):
        start = anchor - timedelta(days=7-day)
        add(plan_event(start, seq, start.astimezone(PLANT_TZ).date(), "A", "L1", "WATER_500ML", count))
        for ts, value in [(start, counter), (start + timedelta(hours=23, minutes=59, seconds=59), counter+count)]:
            add(("sensor-readings", "L1-LABELER", {
                "ts": ts.isoformat(timespec="milliseconds"), "seq_no": seq, "line": "L1",
                "machine_id": "L1-LABELER", "state": "RUN", "bottle_count": value,
                "vibration": 0.4, "temp": 55.0, "pressure": 3.2, "current": 12.0,
            }))
        counter += count
    for material in ["CAP", "BOTTLE", "LABEL"]:
        add(inventory_event(anchor, seq, material, qty_on_hand=10000))
    add(plan_event(anchor, seq, anchor.astimezone(PLANT_TZ).date(), "A", "L1", "WATER_500ML", 12000))
    if scenario == "receipt":
        add(inventory_event(anchor+timedelta(minutes=1), seq, "CAP", qty_on_hand=15000, qty_received=5000))
    if scenario == "plan-change":
        add(plan_event(anchor+timedelta(minutes=1), seq, anchor.astimezone(PLANT_TZ).date(),
                       "A", "L1", "WATER_500ML", 15000))
    if scenario == "reset":
        for seconds, count in [(0, counter), (30, counter+100), (40, 0), (60, 50)]:
            add(("sensor-readings", "L1-LABELER", {
                "ts": (anchor+timedelta(seconds=seconds)).isoformat(timespec="milliseconds"),
                "seq_no": seq, "line": "L1", "machine_id": "L1-LABELER", "state": "RUN",
                "bottle_count": count, "vibration": 0.4, "temp": 55.0, "pressure": 3.2, "current": 12.0,
            }))
    if scenario == "late":
        # Deliberately deliver an older snapshot after the current one.
        add(inventory_event(anchor-timedelta(minutes=1), seq, "CAP", qty_on_hand=9000))
    return records


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--anchor", default="2026-10-30T00:00:00+07:00")
    parser.add_argument("--scenario", choices=["shortage", "receipt", "reset", "late", "plan-change"], default="shortage")
    parser.add_argument("--seq-start", type=int, default=1)
    parser.add_argument("--output", type=Path, help="write replay envelopes as JSONL")
    parser.add_argument("--bootstrap", help="publish to Kafka; omit for JSONL stdout/export")
    args = parser.parse_args()
    if args.seq_start < 1:
        parser.error("--seq-start must be positive")
    events = fixture(datetime.fromisoformat(args.anchor), args.scenario, args.seq_start)
    if args.bootstrap:
        from kafka import KafkaProducer
        producer = KafkaProducer(bootstrap_servers=args.bootstrap, acks="all", retries=5,
                                 key_serializer=str.encode,
                                 value_serializer=lambda value: json.dumps(value, allow_nan=False).encode())
        try:
            for event in events:
                producer.send(event["topic"], key=event["key"], value=event["value"]).get(timeout=30)
            producer.flush(timeout=30)
        finally:
            producer.close(timeout=30)
        print(f"Acknowledged {len(events)} events")
    else:
        content = "".join(json.dumps(event, allow_nan=False)+"\n" for event in events)
        if args.output:
            args.output.write_text(content, encoding="utf-8")
        else:
            print(content, end="")


if __name__ == "__main__":
    main()
