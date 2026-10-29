"""Publishes fake sensor-readings for 12 machines, one record per machine per second.

Only for testing the Spark framework until the TV1 simulator is ready; not a replacement for it.
Usage: python tools/produce_sample.py [--bootstrap 127.0.0.1:9092] [--seconds 0] [--stop-prob 0.002]
                                      [--degrade L1-CAPPER] [--degrade-rate 0.002]
"""
import argparse
import json
import random
import time
from datetime import datetime, timezone

from kafka import KafkaProducer

LINES = ["L1", "L2", "L3"]
MACHINES = ["MIXER", "FILLER", "CAPPER", "LABELER"]
RATED_BOTTLES_PER_SEC = 4


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--bootstrap", default="127.0.0.1:9092")  # localhost may resolve to ::1, which kafka-python fails on
    parser.add_argument("--seconds", type=int, default=0, help="0 = run until Ctrl+C")
    parser.add_argument("--stop-prob", type=float, default=0.002, help="probability of RUN -> STOP per second")
    parser.add_argument("--degrade", help="machine_id whose vibration, temp and current drift upward over time")
    parser.add_argument("--degrade-rate", type=float, default=0.002, help="relative drift per second of --degrade")
    args = parser.parse_args()

    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap,
        key_serializer=str.encode,
        value_serializer=lambda v: json.dumps(v).encode(),
        acks="all",
    )
    machines = {
        f"{line}-{m}": {"line": line, "seq": 0, "count": 0, "state": "RUN", "stop_left": 0}
        for line in LINES
        for m in MACHINES
    }

    started = time.time()
    tick = 0
    try:
        while args.seconds == 0 or tick < args.seconds:
            now = datetime.now(timezone.utc)
            for machine_id, st in machines.items():
                if st["state"] == "RUN" and random.random() < args.stop_prob:
                    st["state"], st["stop_left"] = "STOP", random.randint(15, 90)
                elif st["state"] == "STOP":
                    st["stop_left"] -= 1
                    if st["stop_left"] <= 0:
                        st["state"] = "RUN"
                running = st["state"] == "RUN"
                drift = args.degrade_rate * tick if machine_id == args.degrade else 0.0
                if running:
                    st["count"] += random.choice([RATED_BOTTLES_PER_SEC - 1, RATED_BOTTLES_PER_SEC])
                st["seq"] += 1
                producer.send("sensor-readings", key=machine_id, value={
                    "ts": now.isoformat(timespec="milliseconds"),
                    "line": st["line"],
                    "machine_id": machine_id,
                    "seq_no": st["seq"],
                    "state": st["state"],
                    "bottle_count": st["count"],
                    "vibration": round(random.gauss(0.45 * (1 + drift) if running else 0.05, 0.03), 4),
                    "temp": round(random.gauss(55 + 10 * drift if running else 35, 1.5), 2),
                    "pressure": round(random.gauss(3.2 if running else 0.0, 0.1), 3),
                    "current": round(random.gauss(12 * (1 + drift / 2) if running else 0.5, 0.6), 2),
                })
            tick += 1
            if tick % 10 == 0:
                print(f"{tick}s: sent {tick * len(machines)} records")
            time.sleep(max(0.0, started + tick - time.time()))
    except KeyboardInterrupt:
        pass
    finally:
        producer.flush()
        producer.close()


if __name__ == "__main__":
    main()
