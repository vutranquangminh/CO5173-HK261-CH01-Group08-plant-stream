"""Ghi dữ liệu thô của cả năm topic ra Parquet theo giờ.

Dùng cho giải pháp B và tính lại KPI offline (pandas) khi kiểm tra correctness.
Đường dẫn: <PARQUET_ROOT>/<topic>/dt=yyyy-MM-dd/hour=HH/part-*.parquet
"""
from pyspark.sql import functions as F

from common.schemas import TOPIC_SCHEMAS
from common.session import get_spark
from common.streaming import await_all, read_topic, start_parquet

JOB = "raw_to_parquet"


def main() -> None:
    spark = get_spark(JOB)
    queries = []
    for topic in TOPIC_SCHEMAS:
        df = (
            read_topic(spark, topic)
            .withColumn("dt", F.date_format("ts", "yyyy-MM-dd"))
            .withColumn("hour", F.date_format("ts", "HH"))
        )
        queries.append(start_parquet(df, JOB, topic, partition_by=["dt", "hour"]))
    await_all(spark, queries)


if __name__ == "__main__":
    main()
