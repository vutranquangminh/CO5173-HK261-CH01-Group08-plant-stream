"""BR5: detect defective bottles and defect-rate spikes from ``qc-results``.

Outputs:
  * defect_rate: one defect-rate aggregate per line and one-minute event-time window.
  * defective_bottles: every QC result whose ``result`` is not ``OK``.
  * alerts: a DEFECT_RATE_HIGH alert when a minute's rate exceeds the configured threshold.

Set DEFECT_RATE_THRESHOLD to a decimal between 0 and 1 (default: 0.05). The
same job supports Solution A (KEYSPACE=plant, RUN_MODE=stream) and Solution B
(KEYSPACE=plant_b, RUN_MODE=batch).
"""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from common.config import CFG
from common.schemas import QC
from common.session import get_spark
from common.streaming import await_all, day_of, read_topic, start_cassandra

JOB = "br5_defects"
DEFECT_RATE_TABLE = "defect_rate"
DEFECTIVE_BOTTLES_TABLE = "defective_bottles"
ALERTS_TABLE = "alerts"


def is_defect() -> F.Column:
    """Return the shared BR5 rule: every non-null result other than OK is a defect."""
    return F.col("result").isNotNull() & (F.col("result") != F.lit("OK"))


def defect_rates(qc: DataFrame) -> DataFrame:
    """Aggregate QC results per line and event-time minute for ``defect_rate``."""
    by_minute = (
        qc.withWatermark("ts", CFG.watermark)
        .groupBy("line", F.window("ts", "1 minute"))
        .agg(
            F.count(F.lit(1)).alias("total"),
            F.sum(F.when(is_defect(), 1).otherwise(0)).alias("defects"),
            F.collect_list(F.when(is_defect(), F.col("result"))).alias("defect_codes"),
            F.max("ts").alias("last_event_ts"),
        )
    )
    codes = F.array_distinct(F.col("defect_codes"))
    defects_by_type = F.map_from_arrays(
        codes,
        F.transform(codes, lambda code: F.size(F.filter(F.col("defect_codes"), lambda item: item == code))),
    )
    return by_minute.select(
        "line",
        day_of("window.start").alias("day"),
        F.col("window.start").alias("minute_ts"),
        F.col("total").cast("bigint").alias("total"),
        F.col("defects").cast("bigint").alias("defects"),
        (F.col("defects") / F.col("total")).cast("double").alias("defect_rate"),
        defects_by_type.alias("defects_by_type"),
        "last_event_ts",
    )


def defective_bottles(qc: DataFrame) -> DataFrame:
    """Keep individual failed QC records for the latest-defects QA table."""
    return qc.where(is_defect()).select(
        "line",
        day_of("ts").alias("day"),
        "ts",
        "bottle_id",
        "batch_id",
        "result",
        "score",
    )


def defect_rate_alerts(rates: DataFrame) -> DataFrame:
    """Create one idempotent alert per line and minute when the defect rate exceeds the threshold."""
    threshold = F.lit(CFG.defect_rate_threshold)
    return rates.where(F.col("defect_rate") > threshold).select(
        F.col("line").alias("target"),
        "day",
        # minute_ts is stable while a window is recomputed, so Cassandra upserts one alert per spike.
        F.col("minute_ts").alias("ts"),
        F.lit("DEFECT_RATE_HIGH").alias("kind"),
        F.lit("BR5").alias("br"),
        F.lit("WARN").alias("severity"),
        F.format_string(
            "Defect rate %.2f%% exceeded the %.2f%% threshold",
            F.col("defect_rate") * F.lit(100.0),
            threshold * F.lit(100.0),
        ).alias("message"),
        F.col("defect_rate").alias("value"),
        threshold.alias("threshold"),
    )


def main() -> None:
    spark = get_spark(JOB)
    qc = read_topic(spark, QC)
    rates = defect_rates(qc)
    queries = [
        start_cassandra(rates, JOB, DEFECT_RATE_TABLE),
        start_cassandra(defective_bottles(qc), JOB, DEFECTIVE_BOTTLES_TABLE, output_mode="append"),
        start_cassandra(defect_rate_alerts(rates), JOB, ALERTS_TABLE),
    ]
    await_all(spark, queries)


if __name__ == "__main__":
    main()