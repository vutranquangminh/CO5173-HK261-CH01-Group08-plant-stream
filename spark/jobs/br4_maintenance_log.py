"""BR4 input: load maintenance history into maintenance_log.

Batch job. MAINT_PATH points to a CSV (with header) or Parquet file from the seed (issue #2) with columns
machine_id, maint_ts and optionally component and note. Re-running upserts the same rows.
maint_ts without an offset is read in PLANT_TZ (spark.sql.session.timeZone).
"""
import os

from pyspark.sql import functions as F

from common.config import CFG
from common.session import get_spark

JOB = "br4_maintenance_log"
TABLE = "maintenance_log"


def main() -> None:
    path = os.getenv("MAINT_PATH")
    if not path:
        raise SystemExit(f"{JOB}: set MAINT_PATH to the maintenance history file")
    spark = get_spark(JOB)
    reader = spark.read.option("header", "true")
    raw = reader.csv(path) if path.endswith(".csv") else spark.read.parquet(path)
    optional = [F.col(c) if c in raw.columns else F.lit(None).cast("string").alias(c) for c in ("component", "note")]
    history = raw.select("machine_id", F.to_timestamp("maint_ts").alias("maint_ts"), *optional)
    history = history.where(F.col("machine_id").isNotNull() & F.col("maint_ts").isNotNull())

    count = history.count()
    (
        history.write.format("org.apache.spark.sql.cassandra")
        .mode("append")
        .options(keyspace=CFG.keyspace, table=TABLE)
        .save()
    )
    print(f"{JOB}: wrote {count} maintenance records to {CFG.keyspace}.{TABLE}")


if __name__ == "__main__":
    main()
