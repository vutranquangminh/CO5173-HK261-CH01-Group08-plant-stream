"""Job mẫu: copy file này để viết job cho BR của mình.

sensor-readings -> cửa sổ 1 phút theo máy -> bảng sensor_minute.
Đây cũng là mốc tuần 1: dữ liệu đi qua Kafka, Spark vào Cassandra và hiện được một biểu đồ.

Các bước khi copy:
  1. Đổi JOB, TABLE và tạo bảng tương ứng trong cassandra/tables.cql.
  2. Viết transform(): chỉ select đúng các cột của bảng (write_ts do sink tự thêm).
  3. Chạy: bash spark/submit.sh <tên_file_không_đuôi_py>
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
            # bottle_count là bộ đếm cộng dồn; max - min bỏ sót phần tăng giữa hai phút liền kề,
            # BR1 cần chính xác hơn thì dùng chênh lệch so với bản ghi trước của cùng máy.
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
