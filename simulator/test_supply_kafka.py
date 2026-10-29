"""Opt-in Kafka round trip; run only against an initialized local/test broker."""
import json
import os
import time
import unittest
from datetime import datetime

from simulator.supply_fixture import fixture


@unittest.skipUnless(os.getenv("SUPPLY_KAFKA_TEST") == "1", "set SUPPLY_KAFKA_TEST=1 for real Kafka")
class SupplyKafkaTest(unittest.TestCase):
    def test_fixture_round_trip(self):
        from kafka import KafkaConsumer, KafkaProducer, TopicPartition

        bootstrap = os.getenv("KAFKA_BOOTSTRAP", "127.0.0.1:9092")
        events = fixture(datetime.fromisoformat("2026-10-30T00:00:00+07:00"))
        consumer = KafkaConsumer(bootstrap_servers=bootstrap, enable_auto_commit=False,
                                 value_deserializer=lambda b: json.loads(b), key_deserializer=lambda b: b.decode())
        producer = None
        try:
            partitions = [TopicPartition(topic, partition) for topic in sorted({e["topic"] for e in events})
                          for partition in consumer.partitions_for_topic(topic)]
            consumer.assign(partitions)
            for partition, offset in consumer.end_offsets(partitions).items():
                consumer.seek(partition, offset)
            producer = KafkaProducer(bootstrap_servers=bootstrap, acks="all", key_serializer=str.encode,
                                     value_serializer=lambda e: json.dumps(e).encode())
            for event in events:
                producer.send(event["topic"], key=event["key"], value=event["value"]).get(timeout=30)
            producer.flush(timeout=30)
            seen = []
            deadline = time.monotonic()+30
            while len(seen) < len(events) and time.monotonic() < deadline:
                for rows in consumer.poll(timeout_ms=1000).values():
                    seen.extend({"topic": r.topic, "key": r.key, "value": r.value} for r in rows)
            self.assertEqual(sorted(seen, key=lambda e: e["value"]["seq_no"]), events)
        finally:
            if producer:
                producer.close(timeout=30)
            consumer.close()


if __name__ == "__main__":
    unittest.main()
