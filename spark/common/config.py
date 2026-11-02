"""Configuration from environment variables; the same code runs solutions A and B.

Solution A: KEYSPACE=plant   RUN_MODE=stream  (processingTime trigger, runs continuously)
Solution B: KEYSPACE=plant_b RUN_MODE=batch   (availableNow trigger, run on a schedule, then exits)
"""
import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Config:
    kafka_bootstrap: str = os.getenv("KAFKA_BOOTSTRAP", "127.0.0.1:9092")
    starting_offsets: str = os.getenv("STARTING_OFFSETS", "earliest")
    cassandra_host: str = os.getenv("CASSANDRA_HOST", "localhost")
    cassandra_port: str = os.getenv("CASSANDRA_PORT", "9042")
    keyspace: str = os.getenv("KEYSPACE", "plant")
    run_mode: str = os.getenv("RUN_MODE", "stream")
    trigger_seconds: int = int(os.getenv("TRIGGER_SECONDS", "5"))
    watermark: str = os.getenv("WATERMARK", "30 seconds")
    defect_rate_threshold: float = float(os.getenv("DEFECT_RATE_THRESHOLD", "0.05"))
    plant_tz: str = os.getenv("PLANT_TZ", "Asia/Ho_Chi_Minh")
    shuffle_partitions: int = int(os.getenv("SHUFFLE_PARTITIONS", "4"))
    checkpoint_root: str = os.getenv("CHECKPOINT_ROOT", "./checkpoints")
    parquet_root: str = os.getenv("PARQUET_ROOT", "./data/raw")

    @property
    def is_batch(self) -> bool:
        return self.run_mode == "batch"

    def checkpoint_dir(self, job: str, sink: str) -> str:
        # Split by keyspace so A and B never share offsets.
        return f"{self.checkpoint_root}/{self.keyspace}/{job}/{sink}"


CFG = Config()

if CFG.run_mode not in ("stream", "batch"):
    raise ValueError(f"RUN_MODE must be 'stream' or 'batch', got {CFG.run_mode!r}")

if not 0 <= CFG.defect_rate_threshold <= 1:
    raise ValueError(
        "DEFECT_RATE_THRESHOLD must be between 0 and 1, "
        f"got {CFG.defect_rate_threshold!r}"
    )
