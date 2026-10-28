"""Template job: copy this file to write the job for your BR.

sensor-readings -> 1-minute window per machine -> table sensor_minute.
This is also the week 1 milestone: data flows through Kafka and Spark into Cassandra and shows on a chart.

After copying:
  1. Change JOB and TABLE, and add the table to cassandra/tables.cql.
  2. Write transform(): select exactly the table columns (the sink adds write_ts).
  3. Run: bash spark/submit.sh <file_name_without_.py>
"""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from common.config import CFG
from common.schemas import SENSOR
from common.session import get_spark
from common.streaming import await_all, day_of, read_topic, start_cassandra

JOB = "template_job"
TABLE = "sensor_minute"


def transform(sensor: DataFrame) -> DataFrame:
    minute = (
        sensor.withWatermark("ts", CFG.watermark)
        .groupBy("machine_id", "line", F.window("ts", "1 minute"))
        .agg(
            F.count(F.lit(1)).cast("int").alias("samples"),
            F.sum(F.when(F.col("state") == "RUN", 1).otherwise(0)).cast("int").alias("run_seconds"),
            # bottle_count is cumulative; max - min misses the increment between adjacent minutes.
            # BR1 needs exact counts, so use the delta from the previous record of the same machine.
            (F.max("bottle_count") - F.min("bottle_count")).alias("bottles"),
            F.avg("vibration").alias("vibration_avg"),
            F.avg("temp").alias("temp_avg"),
            F.avg("pressure").alias("pressure_avg"),
            F.avg("current").alias("current_avg"),
            F.max("ts").alias("last_event_ts"),
        )
    )
    return minute.select(
        "machine_id",
        day_of("window.start").alias("day"),
        F.col("window.start").alias("minute_ts"),
        "line",
        "samples",
        "run_seconds",
        "bottles",
        "vibration_avg",
        "temp_avg",
        "pressure_avg",
        "current_avg",
        "last_event_ts",
    )


def main() -> None:
    spark = get_spark(JOB)
    sensor = read_topic(spark, SENSOR)
    query = start_cassandra(transform(sensor), JOB, TABLE)
    await_all(spark, [query])


if __name__ == "__main__":
    main()
