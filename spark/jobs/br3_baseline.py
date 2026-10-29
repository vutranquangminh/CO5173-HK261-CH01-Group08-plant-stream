"""BR3 baseline: per-machine mean and standard deviation of vibration, temp and current while running.

Batch job; run it once before br3_machine_health, and again whenever the seed changes.
Source: SEED_PATH (Parquet from the seed, issue #2) when set, otherwise the raw sensor-readings Parquet written by
raw_to_parquet. The source needs machine_id, line, vibration, temp, current and, optionally, state.
Writes machine_baseline in KEYSPACE (run once per keyspace for solutions A and B).
"""
import os

from pyspark.sql import functions as F

from common.config import CFG
from common.schemas import SENSOR
from common.session import get_spark

JOB = "br3_baseline"
TABLE = "machine_baseline"
METRICS = ["vibration", "temp", "current"]


def main() -> None:
    spark = get_spark(JOB)
    seed_path = os.getenv("SEED_PATH")
    source = "seed" if seed_path else "raw"
    readings = spark.read.parquet(seed_path or f"{CFG.parquet_root}/{SENSOR}")
    if "state" in readings.columns:
        readings = readings.where(F.col("state") == "RUN")

    aggs = [F.first("line").alias("line")]
    for m in METRICS:
        aggs += [F.avg(m).alias(f"{m}_mean"), F.stddev_samp(m).alias(f"{m}_std")]
    baseline = readings.groupBy("machine_id").agg(*aggs).withColumn("source", F.lit(source))

    count = baseline.count()
    if count == 0:
        raise SystemExit(f"{JOB}: no running readings found in the {source} source")
    (
        baseline.write.format("org.apache.spark.sql.cassandra")
        .mode("append")
        .options(keyspace=CFG.keyspace, table=TABLE)
        .save()
    )
    print(f"{JOB}: wrote {count} machines to {CFG.keyspace}.{TABLE} from the {source} source")


if __name__ == "__main__":
    main()
