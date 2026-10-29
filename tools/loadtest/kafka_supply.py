"""Measure ERP transport with real plugin payloads on an isolated disposable topic."""
import argparse
import json
import math
import threading
import time
import uuid
from array import array
from datetime import datetime, timezone
from pathlib import Path

from kafka import KafkaConsumer, KafkaProducer, TopicPartition
from kafka.admin import KafkaAdminClient, NewTopic

from simulator.supply import inventory_event


def percentile(values, fraction):
    return values[max(0, math.ceil(len(values)*fraction)-1)] if values else None


def run(bootstrap, count, rate, timeout):
    topic = "nhatthien-load-"+uuid.uuid4().hex
    admin = KafkaAdminClient(bootstrap_servers=bootstrap)
    created = False
    producer = consumer = None
    thread = None
    stop = threading.Event()
    try:
        admin.create_topics([NewTopic(topic, num_partitions=3, replication_factor=1)])
        created = True
        consumer = KafkaConsumer(bootstrap_servers=bootstrap, enable_auto_commit=False,
                                 auto_offset_reset="earliest", value_deserializer=lambda b: json.loads(b),
                                 key_deserializer=lambda b: b.decode(), max_poll_records=2000)
        consumer.assign([TopicPartition(topic, p) for p in range(3)])
        consumer.seek_to_beginning()
        producer = KafkaProducer(bootstrap_servers=bootstrap, acks="all", retries=5, linger_ms=5,
                                 key_serializer=str.encode, value_serializer=lambda v: json.dumps(v).encode())
        sent_at = array("d", [0])*(count+1)
        latencies = array("d")
        seen = bytearray(count+1)
        errors = []
        duplicates = invalid = received = acknowledged = 0
        materials = ("CAP", "BOTTLE", "LABEL")
        start = time.perf_counter()
        deadline = start+timeout

        def consume():
            nonlocal duplicates, invalid, received
            completed_at = None
            try:
                while not stop.is_set() and time.perf_counter() < deadline:
                    if completed_at is not None and time.perf_counter()-completed_at >= 1:
                        break
                    for messages in consumer.poll(timeout_ms=250).values():
                        for message in messages:
                            value = message.value
                            seq = value.get("seq_no", 0)
                            if not isinstance(seq, int) or not 1 <= seq <= count:
                                invalid += 1
                                continue
                            if seen[seq]:
                                duplicates += 1
                                continue
                            seen[seq] = 1
                            material = materials[(seq-1) % 3]
                            if (message.key != material or value.get("material") != material
                                    or value.get("qty_on_hand") != float(10000+seq % 1000)
                                    or value.get("qty_received") != 0.0
                                    or value.get("reorder_point") != 2000.0
                                    or value.get("lead_time_days") != 2
                                    or datetime.fromisoformat(value["ts"]).utcoffset() is None):
                                invalid += 1
                            latencies.append((time.perf_counter()-sent_at[seq])*1000)
                            received += 1
                            if received == count:
                                completed_at = time.perf_counter()
            except Exception as error:
                errors.append(type(error).__name__+": "+str(error))

        thread = threading.Thread(target=consume, daemon=True)
        thread.start()

        def ack(_metadata):
            nonlocal acknowledged
            acknowledged += 1

        for seq in range(1, count+1):
            if errors or time.perf_counter() >= deadline:
                raise RuntimeError("load test failed or exceeded timeout while producing")
            if rate:
                time.sleep(max(0, start+(seq-1)/rate-time.perf_counter()))
            _, key, value = inventory_event(datetime.now(timezone.utc), seq, materials[(seq-1) % 3],
                                           qty_on_hand=10000+seq % 1000)
            sent_at[seq] = time.perf_counter()
            producer.send(topic, key=key, value=value).add_callback(ack).add_errback(
                lambda error: errors.append(type(error).__name__+": "+str(error)))
        producer.flush(timeout=max(1, deadline-time.perf_counter()))
        publish_seconds = time.perf_counter()-start
        thread.join(timeout=max(1, deadline-time.perf_counter()+1))
        if thread.is_alive():
            raise RuntimeError("consumer did not terminate within timeout")
        elapsed = time.perf_counter()-start
        sorted_latencies = sorted(latencies)
        result = {
            "scope": "ERP plugin -> isolated Kafka topic -> validating consumer; no Spark/Cassandra/API load",
            "records_requested": count, "acknowledged": acknowledged, "unique_received": received,
            "missing": count-received, "duplicates": duplicates, "invalid": invalid, "errors": errors,
            "publish_seconds": publish_seconds, "total_seconds": elapsed,
            "publish_records_per_second": acknowledged/publish_seconds,
            "receive_records_per_second": received/elapsed, "configured_rate": rate,
            "publish_to_observe_ms": {"p50": percentile(sorted_latencies, .5),
                                      "p95": percentile(sorted_latencies, .95),
                                      "p99": percentile(sorted_latencies, .99)},
            "passed": acknowledged == count == received and not (duplicates or invalid or errors),
        }
        return result
    finally:
        stop.set()
        if thread:
            thread.join(timeout=5)
        if producer:
            producer.close(timeout=10)
        if consumer:
            consumer.close()
        # topic is generated here, never a caller-supplied or application topic.
        if created:
            admin.delete_topics([topic])
        admin.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap", default="127.0.0.1:9092")
    parser.add_argument("--records", type=int, choices=[10000, 100000, 1000000], default=10000)
    parser.add_argument("--rate", type=int, default=5000, help="0 = unlimited")
    parser.add_argument("--timeout", type=int, default=300)
    parser.add_argument("--output", type=Path, default=Path("load-results.json"))
    args = parser.parse_args()
    if args.rate < 0 or not 10 <= args.timeout <= 1800:
        parser.error("rate must be nonnegative and timeout must be 10..1800 seconds")
    result = run(args.bootstrap, args.records, args.rate, args.timeout)
    args.output.write_text(json.dumps(result, indent=2)+"\n", encoding="utf-8")
    print(json.dumps(result, indent=2))
    if not result["passed"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
