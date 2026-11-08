package vn.edu.hcmut.plantstream.spark.jobs;

import static org.apache.spark.sql.functions.avg;
import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.first;
import static org.apache.spark.sql.functions.lit;
import static org.apache.spark.sql.functions.stddev_samp;

import java.util.Arrays;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import vn.edu.hcmut.plantstream.spark.Config;
import vn.edu.hcmut.plantstream.spark.Job;
import vn.edu.hcmut.plantstream.spark.Schemas;

/**
 * BR3 baseline: per-machine mean and standard deviation of vibration, temp and current while running.
 *
 * <p>Batch job; run it once before {@code br3_machine_health}, and again whenever the seed changes. Source:
 * {@code SEED_PATH} (Parquet from the seed, issue #2) when set, otherwise the raw sensor-readings Parquet written by
 * {@code raw_to_parquet}. The source needs machine_id, line, vibration, temp, current and, optionally, state. Writes
 * {@code machine_baseline} in {@code KEYSPACE} (run once per keyspace for solutions A and B).
 */
public final class Br3Baseline implements Job {
  public static final String NAME = "br3_baseline";
  static final String TABLE = "machine_baseline";

  public static Dataset<Row> baseline(Dataset<Row> readings, String source) {
    if (Arrays.asList(readings.columns()).contains("state")) {
      readings = readings.where(col("state").equalTo("RUN"));
    }
    return readings.groupBy("machine_id")
        .agg(
            first("line").alias("line"),
            avg("vibration").alias("vibration_mean"),
            stddev_samp("vibration").alias("vibration_std"),
            avg("temp").alias("temp_mean"),
            stddev_samp("temp").alias("temp_std"),
            avg("current").alias("current_mean"),
            stddev_samp("current").alias("current_std"))
        .withColumn("source", lit(source));
  }

  @Override
  public void run(SparkSession spark) {
    String seedPath = Config.env("SEED_PATH", "");
    String source = seedPath.isEmpty() ? "raw" : "seed";
    String path = seedPath.isEmpty() ? Config.PARQUET_ROOT + "/" + Schemas.SENSOR : seedPath;
    Dataset<Row> baseline = baseline(spark.read().parquet(path), source).cache();

    long machines = baseline.count();
    if (machines == 0) {
      throw new IllegalStateException(NAME + ": no running readings found in the " + source + " source");
    }
    // machine_baseline has no write_ts column, so this uses the plain writer instead of Streams.writeCassandra().
    baseline.write()
        .format("org.apache.spark.sql.cassandra")
        .mode("append")
        .option("keyspace", Config.KEYSPACE)
        .option("table", TABLE)
        .save();
    System.out.printf("%s: wrote %d machines to %s.%s from the %s source%n",
        NAME, machines, Config.KEYSPACE, TABLE, source);
  }
}
