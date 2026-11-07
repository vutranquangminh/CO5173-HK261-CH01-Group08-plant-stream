package vn.edu.hcmut.plantstream.spark.jobs;

import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.lit;
import static org.apache.spark.sql.functions.to_timestamp;

import java.util.Arrays;
import java.util.List;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import vn.edu.hcmut.plantstream.spark.Config;
import vn.edu.hcmut.plantstream.spark.Job;

/**
 * BR4 input: loads maintenance history into {@code maintenance_log}.
 *
 * <p>Batch job. {@code MAINT_PATH} points to a CSV (with header) or Parquet file from the seed (issue #2) with columns
 * machine_id, maint_ts and optionally component and note. {@code maint_ts} without an offset is read in
 * {@code PLANT_TZ}. Re-running upserts the same rows.
 */
public final class Br4MaintenanceLog implements Job {
  public static final String NAME = "br4_maintenance_log";
  static final String TABLE = "maintenance_log";

  public static Dataset<Row> history(Dataset<Row> raw) {
    List<String> columns = Arrays.asList(raw.columns());
    Column component = columns.contains("component") ? col("component") : lit(null).cast("string");
    Column note = columns.contains("note") ? col("note") : lit(null).cast("string");
    return raw.select(
            col("machine_id"),
            to_timestamp(col("maint_ts")).alias("maint_ts"),
            component.alias("component"),
            note.alias("note"))
        .where(col("machine_id").isNotNull().and(col("maint_ts").isNotNull()));
  }

  @Override
  public void run(SparkSession spark) {
    String path = Config.env("MAINT_PATH", "");
    if (path.isEmpty()) {
      throw new IllegalArgumentException(NAME + ": set MAINT_PATH to the maintenance history file");
    }
    Dataset<Row> raw = path.endsWith(".csv")
        ? spark.read().option("header", "true").csv(path)
        : spark.read().parquet(path);
    Dataset<Row> history = history(raw).cache();
    long records = history.count();
    // maintenance_log has no write_ts column, so this uses the plain writer instead of Streams.writeCassandra().
    history.write()
        .format("org.apache.spark.sql.cassandra")
        .mode("append")
        .option("keyspace", Config.KEYSPACE)
        .option("table", TABLE)
        .save();
    System.out.printf("%s: wrote %d maintenance records to %s.%s%n", NAME, records, Config.KEYSPACE, TABLE);
  }
}
