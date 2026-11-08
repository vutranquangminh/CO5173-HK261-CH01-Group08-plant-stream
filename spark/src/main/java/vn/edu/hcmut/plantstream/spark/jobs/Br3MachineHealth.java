package vn.edu.hcmut.plantstream.spark.jobs;

import static org.apache.spark.sql.functions.abs;
import static org.apache.spark.sql.functions.avg;
import static org.apache.spark.sql.functions.broadcast;
import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.greatest;
import static org.apache.spark.sql.functions.least;
import static org.apache.spark.sql.functions.lit;
import static org.apache.spark.sql.functions.max;
import static org.apache.spark.sql.functions.when;
import static org.apache.spark.sql.functions.window;

import java.util.List;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import vn.edu.hcmut.plantstream.spark.Config;
import vn.edu.hcmut.plantstream.spark.Job;
import vn.edu.hcmut.plantstream.spark.Schemas;
import vn.edu.hcmut.plantstream.spark.Streams;

/**
 * BR3 machine health: per-minute health score of each machine from its sensor readings.
 *
 * <p>sensor-readings (RUN only) joined with {@code machine_baseline} -> 1-minute window per machine ->
 * {@code machine_health}. {@code z = (window average - baseline mean) / baseline std} for vibration, temp and
 * current; {@code health = 100 - HEALTH_K x max |z|}, clamped to 0..100. A stopped minute has no RUN readings and
 * writes no row. Run {@code br3_baseline} first; the baseline is read once at start, so restart this job after
 * rebuilding it.
 */
public final class Br3MachineHealth implements Job {
  public static final String NAME = "br3_machine_health";
  static final String TABLE = "machine_health";
  static final double HEALTH_K = Double.parseDouble(Config.env("HEALTH_K", "10"));
  private static final String[] METRICS = {"vibration", "temp", "current"};

  static Dataset<Row> loadBaseline(SparkSession spark) {
    Dataset<Row> baseline = spark.read()
        .format("org.apache.spark.sql.cassandra")
        .option("keyspace", Config.KEYSPACE)
        .option("table", "machine_baseline")
        .load()
        .select("machine_id", "vibration_mean", "vibration_std", "temp_mean", "temp_std", "current_mean",
            "current_std");
    List<Row> rows = baseline.collectAsList();
    if (rows.isEmpty()) {
      throw new IllegalStateException(NAME + ": " + Config.KEYSPACE + ".machine_baseline is empty; run br3_baseline");
    }
    // A local copy: joining a stream with the Cassandra relation itself triggers the connector's direct join,
    // which fails on streaming plans.
    return baseline.sparkSession().createDataFrame(rows, baseline.schema());
  }

  private static Column zScore(String metric) {
    Column std = col(metric + "_std");
    return when(std.gt(0), col(metric + "_avg").minus(col(metric + "_mean")).divide(std)).otherwise(lit(0.0));
  }

  public static Dataset<Row> transform(Dataset<Row> sensor, Dataset<Row> baseline, double healthK) {
    Dataset<Row> running = sensor.withWatermark("ts", Config.WATERMARK)
        .where(col("state").equalTo("RUN"))
        .join(broadcast(baseline), "machine_id");
    Dataset<Row> minute = running
        .groupBy(col("machine_id"), col("line"), window(col("ts"), "1 minute"),
            col("vibration_mean"), col("vibration_std"), col("temp_mean"), col("temp_std"),
            col("current_mean"), col("current_std"))
        .agg(
            avg("vibration").alias("vibration_avg"),
            avg("temp").alias("temp_avg"),
            avg("current").alias("current_avg"),
            max("ts").alias("last_event_ts"));
    Dataset<Row> scored = minute
        .select(col("machine_id"), col("line"), col("window"), col("last_event_ts"),
            zScore(METRICS[0]).alias("z_vibration"), zScore(METRICS[1]).alias("z_temp"),
            zScore(METRICS[2]).alias("z_current"))
        .withColumn("z_max", greatest(abs(col("z_vibration")), abs(col("z_temp")), abs(col("z_current"))));
    Column health = greatest(lit(0.0), least(lit(100.0), lit(100.0).minus(lit(healthK).multiply(col("z_max")))));
    return scored.select(
        col("machine_id"),
        Streams.dayOf("window.start").alias("day"),
        col("window.start").alias("ts"),
        col("line"),
        health.alias("health"),
        col("z_vibration"),
        col("z_temp"),
        col("z_current"),
        col("z_max"),
        col("last_event_ts"));
  }

  @Override
  public void run(SparkSession spark) throws Exception {
    Dataset<Row> baseline = loadBaseline(spark);
    Dataset<Row> sensor = Streams.readTopic(spark, Schemas.SENSOR);
    Streams.awaitAll(spark, List.of(Streams.startCassandra(transform(sensor, baseline, HEALTH_K), NAME, TABLE,
        "update")));
  }
}
