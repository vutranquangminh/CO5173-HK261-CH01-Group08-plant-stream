"""BR3 machine health: per-minute health score of each machine from its sensor readings.

sensor-readings (RUN only) joined with machine_baseline -> 1-minute window per machine -> machine_health.
z = (window average - baseline mean) / baseline std for vibration, temp and current;
health = 100 - HEALTH_K x max |z|, clamped to 0..100. A stopped minute has no RUN readings and writes no row.
Run br3_baseline first; the baseline is read once at start, so restart this job after rebuilding it.
"""
import os

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from common.config import CFG
from common.schemas import SENSOR
from common.session import get_spark
from common.streaming import await_all, day_of, read_topic, start_cassandra

JOB = "br3_machine_health"
TABLE = "machine_health"
HEALTH_K = float(os.getenv("HEALTH_K", "10"))
METRICS = ["vibration", "temp", "current"]
BASELINE_COLUMNS = [f"{m}_{s}" for m in METRICS for s in ("mean", "std")]


def load_baseline(spark: SparkSession) -> DataFrame:
    baseline = (
        spark.read.format("org.apache.spark.sql.cassandra")
        .options(keyspace=CFG.keyspace, table="machine_baseline")
        .load()
        .select("machine_id", *BASELINE_COLUMNS)
    )
    rows = baseline.collect()
    if not rows:
        raise SystemExit(f"{JOB}: {CFG.keyspace}.machine_baseline is empty; run br3_baseline first")
    # A local copy: joining a stream with the Cassandra relation itself triggers the connector's direct join,
    # which fails on streaming plans.
    return spark.createDataFrame(rows, baseline.schema)


def z_score(metric: str) -> F.Column:
    std = F.col(f"{metric}_std")
    return F.when(std > 0, (F.col(f"{metric}_avg") - F.col(f"{metric}_mean")) / std).otherwise(F.lit(0.0))


def transform(sensor: DataFrame, baseline: DataFrame) -> DataFrame:
    running = (
        sensor.withWatermark("ts", CFG.watermark)
        .where(F.col("state") == "RUN")
        .join(F.broadcast(baseline), "machine_id")
    )
    minute = running.groupBy("machine_id", "line", F.window("ts", "1 minute"), *BASELINE_COLUMNS).agg(
        *[F.avg(m).alias(f"{m}_avg") for m in METRICS],
        F.max("ts").alias("last_event_ts"),
    )
    scored = minute.select(
        "machine_id",
        "line",
        "window",
        "last_event_ts",
        *[z_score(m).alias(f"z_{m}") for m in METRICS],
    ).withColumn("z_max", F.greatest(*[F.abs(F.col(f"z_{m}")) for m in METRICS]))
    health = F.greatest(F.lit(0.0), F.least(F.lit(100.0), F.lit(100.0) - F.lit(HEALTH_K) * F.col("z_max")))
    return scored.select(
        "machine_id",
        day_of("window.start").alias("day"),
        F.col("window.start").alias("ts"),
        "line",
        health.alias("health"),
        "z_vibration",
        "z_temp",
        "z_current",
        "z_max",
        "last_event_ts",
    )


def main() -> None:
    spark = get_spark(JOB)
    baseline = load_baseline(spark)
    sensor = read_topic(spark, SENSOR)
    query = start_cassandra(transform(sensor, baseline), JOB, TABLE)
    await_all(spark, [query])


if __name__ == "__main__":
    main()
