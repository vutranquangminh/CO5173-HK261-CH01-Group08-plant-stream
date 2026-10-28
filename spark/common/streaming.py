"""Đọc Kafka, ghi Cassandra và Parquet, chọn trigger theo giải pháp A hoặc B."""
from typing import Callable, Iterable, Optional

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import DataStreamWriter, StreamingQuery

from common.config import CFG
from common.schemas import TOPIC_SCHEMAS


def read_topic(spark: SparkSession, topic: str) -> DataFrame:
    """Stream một topic đã parse theo contract, kèm metadata Kafka.

    Cột trả về: các trường của schema + kafka_ts, partition, offset.
    Bản ghi không parse được hoặc thiếu ts bị bỏ (from_json trả struct toàn null chứ không trả null).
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
    """Cột day cho khóa phân vùng, theo múi giờ nhà máy (spark.sql.session.timeZone)."""
    return F.to_date(F.col(ts_col))


def cassandra_writer(table: str, keyspace: Optional[str] = None) -> Callable[[DataFrame, int], None]:
    """Hàm cho foreachBatch: thêm write_ts rồi upsert vào bảng Cassandra.

    DataFrame chỉ được chứa các cột có trong bảng (connector báo lỗi nếu thừa cột).
    """
    ks = keyspace or CFG.keyspace

    def _write(batch_df: DataFrame, batch_id: int) -> None:
        (
            batch_df.withColumn("write_ts", F.current_timestamp())
            .write.format("org.apache.spark.sql.cassandra")
            .mode("append")
            .options(keyspace=ks, table=table)
            .save()
        )

    return _write


def with_trigger(writer: DataStreamWriter) -> DataStreamWriter:
    if CFG.is_batch:
        return writer.trigger(availableNow=True)
    return writer.trigger(processingTime=f"{CFG.trigger_seconds} seconds")


def start_cassandra(df: DataFrame, job: str, table: str, output_mode: str = "update") -> StreamingQuery:
    """Chạy query ghi df vào bảng Cassandra, checkpoint tại checkpoints/<keyspace>/<job>/<table>.

    output_mode "update" hợp với aggregate theo cửa sổ: mỗi micro-batch upsert lại các cửa sổ
    vừa thay đổi, Cassandra giữ giá trị mới nhất theo khóa chính.
    """
    writer = (
        df.writeStream.queryName(f"{job}:{table}")
        .outputMode(output_mode)
        .foreachBatch(cassandra_writer(table))
        .option("checkpointLocation", CFG.checkpoint_dir(job, table))
    )
    return with_trigger(writer).start()


def start_parquet(df: DataFrame, job: str, name: str, partition_by: Iterable[str]) -> StreamingQuery:
    """Ghi append ra Parquet tại <PARQUET_ROOT>/<name>/, phân vùng theo partition_by."""
    writer = (
        df.writeStream.queryName(f"{job}:{name}")
        .format("parquet")
        .outputMode("append")
        .option("path", f"{CFG.parquet_root}/{name}")
        .option("checkpointLocation", CFG.checkpoint_dir(job, name))
        .partitionBy(*partition_by)
    )
    if not CFG.is_batch:
        # File Parquet nhỏ quá nhiều nếu ghi mỗi 5 giây, nên dữ liệu thô gom mỗi phút.
        return writer.trigger(processingTime="60 seconds").start()
    return writer.trigger(availableNow=True).start()


def await_all(spark: SparkSession, queries: Iterable[StreamingQuery]) -> None:
    """Stream: chạy đến khi có query lỗi hoặc bị dừng. Batch: chờ mọi query xử lý hết rồi thoát."""
    queries = list(queries)
    if CFG.is_batch:
        for q in queries:
            q.awaitTermination()
    else:
        spark.streams.awaitAnyTermination()
