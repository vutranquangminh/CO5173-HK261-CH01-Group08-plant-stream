"""Kafka source, Cassandra and Parquet sinks, trigger chosen by solution A or B."""
from typing import Callable, Iterable, Optional

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import DataStreamWriter, StreamingQuery

from common.config import CFG
from common.schemas import TOPIC_SCHEMAS


def read_topic(spark: SparkSession, topic: str) -> DataFrame:
    """Streams one topic parsed with its contract schema, plus Kafka metadata.

    Columns: the schema fields + kafka_ts, partition, offset.
    Records that fail to parse or lack ts are dropped (from_json returns an all-null struct, not null).
    """
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", CFG.kafka_bootstrap)
        .option("subscribe", topic)
        .option("startingOffsets", CFG.starting_offsets)
        .load()
    )
    return (
        raw.select(
            F.from_json(F.col("value").cast("string"), TOPIC_SCHEMAS[topic]).alias("v"),
            F.col("timestamp").alias("kafka_ts"),
            "partition",
            "offset",
        )
        .where(F.col("v.ts").isNotNull())
        .select("v.*", "kafka_ts", "partition", "offset")
    )


def day_of(ts_col: str) -> F.Column:
    """The day column for partition keys, in the plant time zone (spark.sql.session.timeZone)."""
    return F.to_date(F.col(ts_col))


def write_cassandra(df: DataFrame, table: str, keyspace: Optional[str] = None) -> None:
    """Adds write_ts, then upserts a (batch) DataFrame into the Cassandra table.

    The DataFrame may only contain columns of the table (the connector rejects extra columns).
    """
    (
        df.withColumn("write_ts", F.current_timestamp())
        .write.format("org.apache.spark.sql.cassandra")
        .mode("append")
        .options(keyspace=keyspace or CFG.keyspace, table=table)
        .save()
    )


def cassandra_writer(table: str, keyspace: Optional[str] = None) -> Callable[[DataFrame, int], None]:
    """foreachBatch function: write_cassandra() for every micro-batch."""

    def _write(batch_df: DataFrame, batch_id: int) -> None:
        write_cassandra(batch_df, table, keyspace)

    return _write


def with_trigger(writer: DataStreamWriter) -> DataStreamWriter:
    if CFG.is_batch:
        return writer.trigger(availableNow=True)
    return writer.trigger(processingTime=f"{CFG.trigger_seconds} seconds")


def start_cassandra(df: DataFrame, job: str, table: str, output_mode: str = "update") -> StreamingQuery:
    """Starts a query writing df to a Cassandra table, checkpointed at checkpoints/<keyspace>/<job>/<table>.

    output_mode "update" suits windowed aggregates: each micro-batch upserts the windows that
    changed, and Cassandra keeps the latest value per primary key.
    """
    writer = (
        df.writeStream.queryName(f"{job}:{table}")
        .outputMode(output_mode)
        .foreachBatch(cassandra_writer(table))
        .option("checkpointLocation", CFG.checkpoint_dir(job, table))
    )
    return with_trigger(writer).start()


def start_parquet(df: DataFrame, job: str, name: str, partition_by: Iterable[str]) -> StreamingQuery:
    """Appends to Parquet at <PARQUET_ROOT>/<name>/, partitioned by partition_by."""
    writer = (
        df.writeStream.queryName(f"{job}:{name}")
        .format("parquet")
        .outputMode("append")
        .option("path", f"{CFG.parquet_root}/{name}")
        .option("checkpointLocation", CFG.checkpoint_dir(job, name))
        .partitionBy(*partition_by)
    )
    if not CFG.is_batch:
        # Writing every 5 seconds creates too many small files, so raw data is flushed every minute.
        return writer.trigger(processingTime="60 seconds").start()
    return writer.trigger(availableNow=True).start()


def await_all(spark: SparkSession, queries: Iterable[StreamingQuery]) -> None:
    """Stream: run until a query fails or is stopped. Batch: wait for every query to drain, then exit."""
    queries = list(queries)
    if CFG.is_batch:
        for q in queries:
            q.awaitTermination()
    else:
        spark.streams.awaitAnyTermination()
