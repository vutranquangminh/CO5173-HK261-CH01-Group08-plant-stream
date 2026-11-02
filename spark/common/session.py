import os

from pyspark.sql import SparkSession

from common.config import CFG


def get_spark(app_name: str) -> SparkSession:
    """SparkSession configured for Cassandra and the plant time zone.

    The Kafka and Cassandra connector packages are loaded by spark/submit.sh (--packages).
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
    progress_path = os.getenv("EVAL_PROGRESS_PATH")
    if progress_path:
        from common.eval_progress import ProgressRecorder

        spark.streams.addListener(ProgressRecorder(progress_path))
    return spark
