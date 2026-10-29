"""BR4 repair plan: rank machines by repair risk and suggest the next planned stop.

Batch job, run hourly (cron, or `make job JOB=br4_repair_plan`). Inputs: the last 24 hours of machine_health and
maintenance_log. Per machine:
  risk = 0.5 x (100 - health_now) / 100
       + 0.3 x min(1, max(0, -slope) / SLOPE_FULL)        slope = least-squares health points per hour over 24 h
       + 0.2 x min(1, days_since_maint / MAINT_FULL_DAYS)  0.5 when the machine has no maintenance record
Machines with risk >= RISK_STOP get the next planned stop: the next shift change at 06:00, 14:00 or 22:00 plant time.
"""
import os
from datetime import datetime, timedelta, timezone

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from common.config import CFG
from common.session import get_spark
from common.streaming import write_cassandra

JOB = "br4_repair_plan"
TABLE = "repair_plan"
SLOPE_FULL = float(os.getenv("SLOPE_FULL", "10"))
MAINT_FULL_DAYS = float(os.getenv("MAINT_FULL_DAYS", "90"))
RISK_STOP = float(os.getenv("RISK_STOP", "0.4"))
SHIFT_CHANGES = (6, 14, 22)


def next_shift_change(now: datetime) -> datetime:
    for day_offset in (0, 1):
        day = now.date() + timedelta(days=day_offset)
        for hour in SHIFT_CHANGES:
            candidate = datetime(day.year, day.month, day.day, hour, tzinfo=now.tzinfo)
            if candidate > now:
                return candidate
    raise AssertionError("unreachable: a shift change always exists within two days")


def plant_now(spark: SparkSession) -> datetime:
    """Current time in PLANT_TZ. The Spark image runs Python 3.8 (no zoneinfo), so the offset comes from the JVM."""
    jvm = spark.sparkContext._jvm
    offset = jvm.java.time.ZoneId.of(CFG.plant_tz).getRules().getOffset(jvm.java.time.Instant.now())
    tz = timezone(timedelta(seconds=offset.getTotalSeconds()))
    return datetime.now(tz).replace(microsecond=0)


def read_table(spark: SparkSession, table: str) -> DataFrame:
    return spark.read.format("org.apache.spark.sql.cassandra").options(keyspace=CFG.keyspace, table=table).load()


def health_trend(spark: SparkSession, plan_ts: datetime) -> DataFrame:
    since = plan_ts - timedelta(hours=24)
    days = [plan_ts.date(), since.date()]
    hours = F.unix_timestamp("ts") / 3600.0
    return (
        read_table(spark, "machine_health")
        .where(F.col("day").isin(days) & (F.col("ts") >= F.lit(since)))
        .withColumn("t", hours)
        .groupBy("machine_id")
        .agg(
            F.first("line").alias("line"),
            F.max_by("health", "ts").alias("health_now"),
            F.covar_pop("t", "health").alias("cov"),
            F.var_pop("t").alias("var"),
        )
        .withColumn("health_slope_24h", F.when(F.col("var") > 0, F.col("cov") / F.col("var")).otherwise(F.lit(0.0)))
        .drop("cov", "var")
    )


def last_maintenance(spark: SparkSession, plan_ts: datetime) -> DataFrame:
    return (
        read_table(spark, "maintenance_log")
        .groupBy("machine_id")
        .agg(F.max("maint_ts").alias("last_maint_ts"))
        .withColumn("days_since_maint", (F.lit(plan_ts).cast("long") - F.col("last_maint_ts").cast("long")) / 86400.0)
        .drop("last_maint_ts")
    )


def rank(trend: DataFrame, maintenance: DataFrame, plan_ts: datetime) -> DataFrame:
    maint_term = F.when(F.col("days_since_maint").isNull(), F.lit(0.5)).otherwise(
        F.least(F.lit(1.0), F.col("days_since_maint") / MAINT_FULL_DAYS)
    )
    risk = (
        0.5 * (100.0 - F.col("health_now")) / 100.0
        + 0.3 * F.least(F.lit(1.0), F.greatest(F.lit(0.0), -F.col("health_slope_24h")) / SLOPE_FULL)
        + 0.2 * maint_term
    )
    maint_text = F.when(F.col("days_since_maint").isNull(), F.lit("no maintenance record")).otherwise(
        F.format_string("%.0f days since maintenance", F.col("days_since_maint"))
    )
    action = F.when(F.col("risk") >= RISK_STOP, F.lit("repair at next stop")).otherwise(F.lit("monitor"))
    order = Window.orderBy(F.col("risk").desc(), F.col("machine_id"))
    return (
        trend.join(maintenance, "machine_id", "left")
        .withColumn("risk", risk)
        .withColumn("rank", F.row_number().over(order))
        .withColumn("next_stop_ts", F.when(F.col("risk") >= RISK_STOP, F.lit(next_shift_change(plan_ts))))
        .withColumn(
            "reason",
            F.format_string(
                "%s: health %.0f, %+.1f pts/h over 24 h, %s",
                action,
                F.col("health_now"),
                F.col("health_slope_24h"),
                maint_text,
            ),
        )
        .select(
            F.lit(plan_ts.date()).alias("day"),
            F.lit(plan_ts).alias("plan_ts"),
            "rank",
            "machine_id",
            "line",
            "risk",
            "health_now",
            "health_slope_24h",
            "days_since_maint",
            "next_stop_ts",
            "reason",
        )
    )


def main() -> None:
    spark = get_spark(JOB)
    plan_ts = plant_now(spark)
    plan = rank(health_trend(spark, plan_ts), last_maintenance(spark, plan_ts), plan_ts).cache()
    count = plan.count()
    if count == 0:
        raise SystemExit(f"{JOB}: no machine_health rows in the last 24 hours; run br3_machine_health first")
    write_cassandra(plan, TABLE)
    print(f"{JOB}: ranked {count} machines at {plan_ts.isoformat()}")
    plan.select("rank", "machine_id", "risk", "reason").show(truncate=False)


if __name__ == "__main__":
    main()
