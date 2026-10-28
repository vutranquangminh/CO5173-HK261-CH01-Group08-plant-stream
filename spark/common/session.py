from pyspark.sql import SparkSession

from common.config import CFG


def get_spark(app_name: str) -> SparkSession:
    """SparkSession đã cấu hình Cassandra và múi giờ nhà máy.

    Gói Kafka và Cassandra connector được nạp qua spark/submit.sh (--packages).
    """
    spark = (
        SparkSession.builder.appName(f"{app_name}[{CFG.keyspace}/{CFG.run_mode}]")
        .config("spark.cassandra.connection.host", CFG.cassandra_host)
        .config("spark.cassandra.connection.port", CFG.cassandra_port)
        .config("spark.sql.session.timeZone", CFG.plant_tz)
        .config("spark.sql.shuffle.partitions", CFG.shuffle_partitions)
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark
