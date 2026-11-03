package vn.edu.hcmut.plantstream.spark.jobs;

import static org.apache.spark.sql.functions.avg;
import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.count;
import static org.apache.spark.sql.functions.lit;
import static org.apache.spark.sql.functions.max;
import static org.apache.spark.sql.functions.min;
import static org.apache.spark.sql.functions.sum;
import static org.apache.spark.sql.functions.when;
import static org.apache.spark.sql.functions.window;

import java.util.List;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import vn.edu.hcmut.plantstream.spark.Config;
import vn.edu.hcmut.plantstream.spark.Job;
import vn.edu.hcmut.plantstream.spark.Schemas;
import vn.edu.hcmut.plantstream.spark.Streams;

/**
 * Template job: copy this class to write the job of your BR.
 *
 * <p>sensor-readings -> 1-minute window per machine -> table {@code sensor_minute}. This is also the M1 milestone:
 * data flows through Kafka and Spark into Cassandra and shows on a chart.
 *
 * <p>After copying: change {@code NAME} and {@code TABLE}, add the table to {@code cassandra/tables.cql}, write
 * {@code transform()} selecting exactly the table columns (the sink adds {@code write_ts}), and register the job in
 * {@code Main}. Run it with {@code make job JOB=<NAME>}.
 */
public final class TemplateJob implements Job {
  public static final String NAME = "template_job";
  static final String TABLE = "sensor_minute";

  public static Dataset<Row> transform(Dataset<Row> sensor) {
    Dataset<Row> minute = sensor.withWatermark("ts", Config.WATERMARK)
        .groupBy(col("machine_id"), col("line"), window(col("ts"), "1 minute"))
        .agg(
            count(lit(1)).cast("int").alias("samples"),
            sum(when(col("state").equalTo("RUN"), 1).otherwise(0)).cast("int").alias("run_seconds"),
            // bottle_count is cumulative; max - min misses the increment between adjacent minutes.
            // BR1 needs exact counts, so use the delta from the previous record of the same machine.
            max("bottle_count").minus(min("bottle_count")).alias("bottles"),
            avg("vibration").alias("vibration_avg"),
            avg("temp").alias("temp_avg"),
            avg("pressure").alias("pressure_avg"),
            avg("current").alias("current_avg"),
            max("ts").alias("last_event_ts"));
    return minute.select(
        col("machine_id"),
        Streams.dayOf("window.start").alias("day"),
        col("window.start").alias("minute_ts"),
        col("line"),
        col("samples"),
        col("run_seconds"),
        col("bottles"),
        col("vibration_avg"),
        col("temp_avg"),
        col("pressure_avg"),
        col("current_avg"),
        col("last_event_ts"));
  }

  @Override
  public void run(SparkSession spark) throws Exception {
    Dataset<Row> sensor = Streams.readTopic(spark, Schemas.SENSOR);
    Streams.awaitAll(spark, List.of(Streams.startCassandra(transform(sensor), NAME, TABLE, "update")));
  }
}
