"""Finite standalone QC/MES adapter until the shared core simulator is merged."""
import argparse
import json
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

from simulator.quality import QualityGenerator


def fixture(anchor: datetime, seconds: int = 120, scenario: str = "rising-defects", seed: int = 8) -> list[dict]:
    """Return deterministic Kafka envelopes; only the value is sent as Kafka value."""
    if seconds < 1:
        raise ValueError("seconds must be positive")
    generator = QualityGenerator(seed=seed)
    records = []
    for tick in range(seconds):
        for topic, key, value in generator.tick(anchor + timedelta(seconds=tick), scenario):
            records.append({"topic": topic, "key": key, "value": value})
    return records


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap", help="Kafka address; omit to print or save JSONL")
    parser.add_argument("--realtime", action="store_true", help="Send Kafka ticks once per second; requires --bootstrap")
    parser.add_argument("--output", type=Path, help="Write topic/key/value envelopes as JSONL")
    parser.add_argument("--scenario", choices=("normal", "rising-defects"), default="rising-defects")
    parser.add_argument("--seconds", type=int, default=120)
    parser.add_argument("--seed", type=int, default=8)
    parser.add_argument("--anchor", type=datetime.fromisoformat,
                        default=None, help="Start time with UTC offset; default: start of current UTC minute")
    args = parser.parse_args()
    if args.bootstrap and args.output:
        parser.error("choose either --bootstrap or --output")
    if args.realtime and not args.bootstrap:
        parser.error("--realtime requires --bootstrap")
    anchor = args.anchor or datetime.now(timezone.utc).replace(second=0, microsecond=0)
    if args.bootstrap:
        from kafka import KafkaProducer

        producer = KafkaProducer(bootstrap_servers=args.bootstrap, key_serializer=str.encode,
                                 value_serializer=lambda v: json.dumps(v, allow_nan=False).encode(), acks="all")
        sent = 0
        try:
            if args.realtime:
                generator = QualityGenerator(seed=args.seed)
                started = time.monotonic()
                for tick in range(args.seconds):
                    now = anchor + timedelta(seconds=tick)
                    events = generator.tick(now, args.scenario)
                    futures = [producer.send(topic, key=key, value=value) for topic, key, value in events]
                    for future in futures:
                        future.get(timeout=30)
                    sent += len(events)
                    time.sleep(max(0.0, started + tick + 1 - time.monotonic()))
            else:
                events = fixture(anchor, args.seconds, args.scenario, args.seed)
                futures = [producer.send(event["topic"], key=event["key"], value=event["value"])
                           for event in events]
                for future in futures:
                    future.get(timeout=30)
                sent = len(events)
        finally:
            producer.flush()
            producer.close()
        print(f"Acknowledged {sent} QC/MES events")
    else:
        events = fixture(anchor, args.seconds, args.scenario, args.seed)
        content = "".join(json.dumps(event, allow_nan=False) + "\n" for event in events)
        if args.output:
            args.output.write_text(content, encoding="utf-8")
        else:
            print(content, end="")


if __name__ == "__main__":
    main()