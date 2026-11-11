"""Python Kafka producer for an explicitly synthetic, inspectable BR7/BR8 live demo."""
import json
import math
import threading
import time
from collections import defaultdict, deque
from datetime import datetime, time as day_time, timedelta, timezone

from kafka import KafkaConsumer, KafkaProducer, TopicPartition

TZ = timezone(timedelta(hours=7))
DAILY = (1000, 1100, 1200, 1000, 1300, 1100, 1000)
MATERIALS = ("CAP", "BOTTLE", "LABEL")
TOPICS = ("erp-inventory", "production-plan", "sensor-readings")
SCENARIOS = ("shortage", "receipt", "plan-up", "plan-down")


def now():
    return datetime.now(TZ).replace(microsecond=0)


class PythonPlant:
    def __init__(self, directory, run_id, bootstrap="127.0.0.1:9092"):
        self.directory, self.run_id, self.bootstrap = directory, run_id, bootstrap
        self.lock = threading.RLock()
        self.stop_event = threading.Event()
        self.seq_base = time.time_ns() // 1000
        self.sequences = defaultdict(lambda: self.seq_base)
        self.counter = sum(DAILY)
        self.stock = {m: 10000.0 for m in MATERIALS}
        self.target, self.rate = 12000, 6
        self.running, self.auto, self.seeded = False, False, False
        self.phase = "Đang gieo lịch sử mẫu"
        self.pending = deque()
        self.sent, self.observed = 0, 0
        self.latest_sent, self.latest_kafka = {}, {}
        self.tail = deque(maxlen=40)
        self.errors = deque(maxlen=8)
        self.offsets = {}
        self.producer = None
        self.consumer = None
        self.cycle_started = time.monotonic()
        self.last_auto_phase = -1
        self.last_plan_day = None

    def connect_and_seed(self):
        self.producer = KafkaProducer(bootstrap_servers=self.bootstrap, acks="all", retries=5,
                                     enable_idempotence=True, key_serializer=str.encode,
                                     value_serializer=lambda value: json.dumps(value, allow_nan=False).encode())
        self.consumer = KafkaConsumer(bootstrap_servers=self.bootstrap, group_id=None,
                                      enable_auto_commit=False, key_deserializer=lambda b: b.decode() if b else None,
                                      value_deserializer=lambda b: json.loads(b.decode()))
        partitions = []
        for topic in TOPICS:
            found = self.consumer.partitions_for_topic(topic)
            if not found:
                raise RuntimeError("Topic has not been initialized: " + topic)
            partitions.extend(TopicPartition(topic, p) for p in sorted(found))
        ends = self.consumer.end_offsets(partitions)
        self.consumer.assign(partitions)
        for tp in partitions:
            self.consumer.seek(tp, ends[tp])
            self.offsets.setdefault(tp.topic, {})[str(tp.partition)] = ends[tp]
        threading.Thread(target=self.observe, daemon=True).start()
        anchor = datetime.combine(now().date(), day_time.min, TZ)
        count = 0
        for index, increment in enumerate(DAILY):
            start = anchor - timedelta(days=7-index)
            self.emit("production-plan", "L1", start,
                      {"shift_date": str(start.date()), "shift": "A", "line": "L1",
                       "product": "WATER_500ML", "target_bottles": increment}, "history-plan")
            self.sensor(start, count, "LABELER", "history-boundary")
            count += increment
            self.sensor(start+timedelta(days=1), count, "LABELER", "history-boundary")
        ts = now()
        self.publish_plans(ts)
        for machine in ("MIXER", "FILLER", "CAPPER", "LABELER"):
            self.sensor(ts, self.counter, machine)
        self.snapshots(ts)
        with self.lock:
            self.seeded = True
            self.phase = "Đã gieo 7 ngày synthetic; chờ Spark/API sẵn sàng"
        threading.Thread(target=self.produce, daemon=True).start()

    def emit(self, topic, key, ts, fields, reason="live"):
        self.sequences[topic+"|"+key] += 1
        value = {"ts": ts.isoformat(timespec="milliseconds"), "seq_no": self.sequences[topic+"|"+key], **fields}
        metadata = self.producer.send(topic, key=key, value=value).get(timeout=20)
        item = {"run_id": self.run_id, "reason": reason, "topic": topic, "key": key, "value": value,
                "partition": metadata.partition, "offset": metadata.offset,
                "acknowledged_at": datetime.now(TZ).isoformat()}
        with self.lock:
            self.sent += 1
            self.latest_sent[topic] = item
        with (self.directory/"python-events.jsonl").open("a", encoding="utf-8") as output:
            output.write(json.dumps(item, ensure_ascii=False)+"\n")

    def sensor(self, ts, count, machine, reason="live"):
        self.emit("sensor-readings", "L1-"+machine, ts,
                  {"line": "L1", "machine_id": "L1-"+machine, "state": "RUN", "bottle_count": count,
                   "vibration": round(.45+.02*math.sin(count/30), 4), "temp": 55.0,
                   "pressure": 3.2, "current": 12.0}, reason)

    def publish_plans(self, ts):
        for day in (ts.date(), ts.date()+timedelta(days=1)):
            for shift in "ABC":
                self.emit("production-plan", "L1", ts,
                          {"shift_date": str(day), "shift": shift, "line": "L1",
                           "product": "WATER_500ML", "target_bottles": self.target}, "plan-version")
        self.last_plan_day = ts.date()

    def snapshots(self, ts, received=0):
        for material in MATERIALS:
            self.emit("erp-inventory", material, ts,
                      {"material": material, "qty_received": float(received), "qty_on_hand": self.stock[material],
                       "reorder_point": 2000.0, "lead_time_days": 2}, self.phase)

    def observe(self):
        try:
            while not self.stop_event.is_set():
                for records in self.consumer.poll(timeout_ms=500, max_records=250).values():
                    for record in records:
                        if record.value.get("seq_no", 0) < self.seq_base:
                            continue
                        item = {"topic": record.topic, "key": record.key, "partition": record.partition,
                                "offset": record.offset, "value": record.value,
                                "observed_at": datetime.now(TZ).isoformat()}
                        with self.lock:
                            self.observed += 1
                            self.latest_kafka[record.topic] = item
                            self.tail.appendleft(item)
                        with (self.directory/"kafka-observed.jsonl").open("a", encoding="utf-8") as output:
                            output.write(json.dumps(item, ensure_ascii=False)+"\n")
        except Exception as error:
            with self.lock:
                self.errors.append("Kafka observer: "+str(error))
        finally:
            self.consumer.close()

    def control(self, action):
        with self.lock:
            if action == "pause":
                self.running, self.auto = False, False
                self.phase = "Đã tạm dừng phát event"
            elif action in ("resume", "auto"):
                self.running = True
                self.auto = action == "auto"
                if self.auto:
                    self.cycle_started, self.last_auto_phase = time.monotonic(), -1
            elif action in SCENARIOS:
                self.auto, self.running = False, True
                self.pending.append(action)
            else:
                raise ValueError("Unknown scenario")

    def produce(self):
        last_second = None
        try:
            while not self.stop_event.wait(.1):
                ts = now()
                with self.lock:
                    if not self.running or ts == last_second:
                        continue
                    last_second = ts
                    if self.auto:
                        phase = int((time.monotonic()-self.cycle_started)//30) % 4
                        if phase != self.last_auto_phase:
                            self.pending.append(SCENARIOS[phase])
                            self.last_auto_phase = phase
                    received, force_snapshot, changed_plan = 0, False, False
                    while self.pending:
                        action = self.pending.popleft()
                        force_snapshot = True
                        if action == "shortage":
                            self.stock = {m: 10000.0 for m in MATERIALS}
                            self.target, changed_plan = 12000, True
                            self.phase = "Kiểm kê demo: stock 10.000, plan 12.000 → thiếu"
                        elif action == "receipt":
                            self.stock = {m: s+10000 for m, s in self.stock.items()}
                            received += 10000
                            self.phase = "Nhận thêm 10.000 mỗi vật tư → hết thiếu"
                        elif action == "plan-up":
                            self.target, changed_plan = 30000, True
                            self.phase = "Tăng kế hoạch 30.000 → cảnh báo thiếu trở lại"
                        elif action == "plan-down":
                            self.target, changed_plan = 8000, True
                            self.phase = "Giảm kế hoạch 8.000 → INFO"
                    self.counter += self.rate
                    self.stock = {m: max(0.0, s-self.rate) for m, s in self.stock.items()}
                    for machine in ("MIXER", "FILLER", "CAPPER", "LABELER"):
                        self.sensor(ts, self.counter, machine)
                    if changed_plan or self.last_plan_day != ts.date():
                        self.publish_plans(ts)
                    if force_snapshot or ts.second % 5 == 0:
                        self.snapshots(ts, received)
        except Exception as error:
            with self.lock:
                self.running = False
                self.errors.append("Python producer: "+str(error))

    def snapshot(self):
        with self.lock:
            return {"seeded": self.seeded, "running": self.running, "auto": self.auto,
                    "phase": self.phase, "counter": self.counter, "stock": dict(self.stock),
                    "target": self.target, "bottles_per_second": self.rate, "sent": self.sent,
                    "observed": self.observed, "latest_sent": dict(self.latest_sent),
                    "latest_kafka": dict(self.latest_kafka), "kafka_tail": list(self.tail),
                    "history_daily": DAILY, "history_ma7": sum(DAILY)/7, "errors": list(self.errors)}

    def close(self):
        self.stop_event.set()
        if self.producer:
            self.producer.close(timeout=5)
