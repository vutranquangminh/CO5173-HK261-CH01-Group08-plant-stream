"""BR6: material lots, QC defects and machine conditions of finished batches.

MES completion events trigger a micro-batch. QC/sensor Kafka logs are read as
bounded snapshots inside foreachBatch, so both streams can be joined without
unbounded stream-stream state or multiplying QC and sensor counts. This assumes
the producer sends the batch's QC/sensor events before its closing MES event.
"""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from common.config import CFG
from common.schemas import MES, QC, SENSOR, TOPIC_SCHEMAS
from common.session import get_spark
from common.streaming import await_all

JOB = "br6_batch_trace"
TABLE = "batch_trace"


def snapshot(spark, topic: str) -> DataFrame:
    """Read a bounded Kafka snapshot; a batch terminates even while producers run."""
    raw = (spark.read.format("kafka")
           .option("kafka.bootstrap.servers", CFG.kafka_bootstrap)
           .option("subscribe", topic)
           .option("startingOffsets", "earliest")
           .option("endingOffsets", "latest").load())
    return (raw.select(F.from_json(F.col("value").cast("string"), TOPIC_SCHEMAS[topic]).alias("v"))
            .where(F.col("v.ts").isNotNull()).select("v.*"))


def trace_rows(finished: DataFrame, qc: DataFrame, sensors: DataFrame) -> DataFrame:
    """One trace per completed batch, with inclusive start and exclusive end."""
    latest = Window.partitionBy("batch_id").orderBy(F.col("ts").desc(), F.col("seq_no").desc())
    batches = (finished.where(F.col("end_ts").isNotNull() & (F.col("end_ts") > F.col("start_ts")))
               .withColumn("rn", F.row_number().over(latest)).where("rn = 1").drop("rn")
               .select("batch_id", "line", "product", "start_ts", "end_ts", "lots"))
    inspections = (qc.dropDuplicates(["line", "bottle_id"]).alias("q").join(batches.alias("b"),
                   (F.col("q.batch_id") == F.col("b.batch_id")) & (F.col("q.line") == F.col("b.line")) &
                   (F.col("q.ts") >= F.col("b.start_ts")) & (F.col("q.ts") < F.col("b.end_ts")))
                   .select(F.col("b.batch_id").alias("batch_id"), F.col("q.result")))
    counts = (inspections.groupBy("batch_id").agg(
        F.count(F.lit(1)).cast("long").alias("bottles_total"),
        F.sum(F.when(F.col("result").isNotNull() & (F.col("result") != "OK"), 1).otherwise(0))
        .cast("long").alias("defects")))

    measurements = (sensors.dropDuplicates(["machine_id", "seq_no"]).alias("s").join(batches.alias("b"),
                    (F.col("s.line") == F.col("b.line")) & (F.col("s.ts") >= F.col("b.start_ts")) &
                    (F.col("s.ts") < F.col("b.end_ts")))
                    .select(F.col("b.batch_id").alias("batch_id"), "s.machine_id", "s.vibration",
                            "s.temp", "s.pressure", "s.current"))
    averages = measurements.groupBy("batch_id").agg(
        F.avg("vibration").alias("vibration_avg"), F.avg("temp").alias("temp_avg"),
        F.avg("pressure").alias("pressure_avg"), F.avg("current").alias("current_avg"))
    machine = (measurements.groupBy("batch_id", "machine_id")
               .agg(F.avg("vibration").alias("machine_vibration")))
    rank = Window.partitionBy("batch_id").orderBy(F.col("machine_vibration").desc_nulls_last(), "machine_id")
    worst = (machine.withColumn("rn", F.row_number().over(rank)).where("rn = 1")
             .select("batch_id", F.col("machine_id").alias("worst_machine")))
    return (batches.join(counts, "batch_id", "left").join(averages, "batch_id", "left")
            .join(worst, "batch_id", "left")
            .select("batch_id", "line", "product", "start_ts", "end_ts",
                    F.map_from_entries("lots").alias("lots"),
                    F.coalesce("bottles_total", F.lit(0)).cast("long").alias("bottles_total"),
                    F.coalesce("defects", F.lit(0)).cast("long").alias("defects"),
                    F.when(F.col("bottles_total") > 0, F.col("defects") / F.col("bottles_total"))
                    .otherwise(F.lit(0.0)).alias("defect_rate"),
                    "vibration_avg", "temp_avg", "pressure_avg", "current_avg", "worst_machine"))


def main() -> None:
    spark = get_spark(JOB)
    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", CFG.kafka_bootstrap)
           .option("subscribe", MES).option("startingOffsets", CFG.starting_offsets).load())
    finished = (raw.select(F.from_json(F.col("value").cast("string"), TOPIC_SCHEMAS[MES]).alias("v"))
                .where(F.col("v.end_ts").isNotNull()).select("v.*"))

    def write_batch(batch: DataFrame, batch_id: int) -> None:
        if batch.isEmpty():
            return
        result = trace_rows(batch, snapshot(spark, QC), snapshot(spark, SENSOR))
        (result.withColumn("write_ts", F.current_timestamp()).write
         .format("org.apache.spark.sql.cassandra").mode("append")
         .options(keyspace=CFG.keyspace, table=TABLE).save())

    writer = (finished.writeStream.queryName(JOB).outputMode("append").foreachBatch(write_batch)
              .option("checkpointLocation", CFG.checkpoint_dir(JOB, TABLE)))
    trigger = writer.trigger(availableNow=True) if CFG.is_batch else writer.trigger(
        processingTime=f"{CFG.trigger_seconds} seconds")
    await_all(spark, [trigger.start()])


if __name__ == "__main__":
    main()