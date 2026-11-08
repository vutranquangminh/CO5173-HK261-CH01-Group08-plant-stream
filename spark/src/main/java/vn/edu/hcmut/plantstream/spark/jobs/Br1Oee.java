package vn.edu.hcmut.plantstream.spark.jobs;

import static org.apache.spark.sql.functions.coalesce;
import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.collect_set;
import static org.apache.spark.sql.functions.expr;
import static org.apache.spark.sql.functions.greatest;
import static org.apache.spark.sql.functions.lit;
import static org.apache.spark.sql.functions.max;
import static org.apache.spark.sql.functions.min;
import static org.apache.spark.sql.functions.size;
import static org.apache.spark.sql.functions.sum;
import static org.apache.spark.sql.functions.unix_timestamp;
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
 * BR1 Live OEE per line: sensor-readings + qc-results -> 1-minute window per line -> table {@code oee_by_line}.
 *
 * <ul>
 *   <li>Availability = run seconds / planned seconds. Planned seconds are the seconds with readings (60 for a
 *       complete minute); a second is lost when any machine of the line is in STOP, because the line is a series.
 *   <li>Performance = bottles / (rated speed x run seconds); bottles are counted at the end of the line (LABELER).
 *       Silent jams and slow running show up here, not in availability.
 *   <li>Quality = OK bottles / inspected bottles from qc-results; 1 while no inspection arrived in the minute
 *       ({@code qc_total = 0} tells the two cases apart).
 *   <li>OEE = A x P x Q.
 * </ul>
 *
 * <p>Both topics are unioned into one stream and aggregated once, so there is a single stateful operator and
 * {@code update} mode keeps the current minute live.
 */
public final class Br1Oee implements Job {
  public static final String NAME = "br1_oee";
  static final String TABLE = "oee_by_line";
  /** Rated speed of a line in bottles per second (36,000 bottles/hour), the same variable as GoldDaily. */
  static final double RATED_SPEED = Double.parseDouble(Config.env("RATED_SPEED", "10"));
  /** The machine whose counter is the line output. */
  static final String OUTPUT_MACHINE = "-LABELER";

  private static final String READING = "S";
  private static final String PREVIOUS = "P";
  private static final String INSPECTION = "Q";

  public static Dataset<Row> transform(Dataset<Row> sensor, Dataset<Row> qc) {
    Column outputCounter = when(col("machine_id").endsWith(OUTPUT_MACHINE), col("bottle_count"));
    Dataset<Row> readings = sensor.select(
        col("line"),
        col("ts").alias("wts"),
        col("ts"),
        lit(READING).alias("src"),
        unix_timestamp(col("ts")).alias("sec"),
        col("state").equalTo("STOP").alias("stopped"),
        outputCounter.cast("long").alias("counter"),
        lit(null).cast("boolean").alias("ok"));
    // bottle_count is cumulative: the bottles of a minute are its last counter minus the last counter before it.
    // Each output reading is also placed 1 s later as the "previous" reading of the next second, so the reading at
    // hh:mm:59 lands in the next minute and the increment across the window boundary is not lost (max - min is).
    Dataset<Row> previous = sensor.where(col("machine_id").endsWith(OUTPUT_MACHINE)).select(
        col("line"),
        expr("ts + INTERVAL 1 SECOND").alias("wts"),
        col("ts"),
        lit(PREVIOUS).alias("src"),
        lit(null).cast("long").alias("sec"),
        lit(null).cast("boolean").alias("stopped"),
        col("bottle_count").cast("long").alias("counter"),
        lit(null).cast("boolean").alias("ok"));
    Dataset<Row> inspections = qc.select(
        col("line"),
        col("ts").alias("wts"),
        col("ts"),
        lit(INSPECTION).alias("src"),
        lit(null).cast("long").alias("sec"),
        lit(null).cast("boolean").alias("stopped"),
        lit(null).cast("long").alias("counter"),
        col("result").equalTo("OK").alias("ok"));

    Dataset<Row> minute = readings.unionByName(previous).unionByName(inspections)
        .withWatermark("wts", Config.WATERMARK)
        .groupBy(col("line"), window(col("wts"), "1 minute"))
        .agg(
            size(collect_set(col("sec"))).alias("planned_seconds"),
            size(collect_set(when(col("stopped"), col("sec")))).alias("stopped_seconds"),
            max(when(col("src").equalTo(READING), col("counter"))).alias("counter_end"),
            min(when(col("src").equalTo(READING), col("counter"))).alias("counter_first"),
            min(when(col("src").equalTo(PREVIOUS), col("counter"))).alias("counter_before"),
            sum(when(col("src").equalTo(INSPECTION), 1).otherwise(0)).alias("qc_total"),
            sum(when(col("ok"), 1).otherwise(0)).alias("bottles_ok"),
            max(when(col("src").notEqual(PREVIOUS), col("ts"))).alias("last_event_ts"))
        // A minute that only holds the shifted last reading of the previous minute has no data of its own.
        .where(col("planned_seconds").gt(0));

    Column planned = col("planned_seconds");
    Column run = planned.minus(col("stopped_seconds"));
    // Without a reading before the window (start of the stream) the first reading of the window is the baseline.
    Column bottles = greatest(col("counter_end").minus(coalesce(col("counter_before"), col("counter_first"))),
        lit(0L));
    Column availability = run.divide(planned);
    Column performance = when(run.gt(0), coalesce(bottles, lit(0L)).divide(run.multiply(RATED_SPEED)))
        .otherwise(0.0);
    Column quality = when(col("qc_total").gt(0), col("bottles_ok").divide(col("qc_total"))).otherwise(1.0);
    return minute.select(
        col("line"),
        Streams.dayOf("window.start").alias("day"),
        col("window.start").alias("minute_ts"),
        planned.alias("planned_seconds"),
        run.cast("int").alias("run_seconds"),
        coalesce(bottles, lit(0L)).alias("bottles_total"),
        col("bottles_ok"),
        col("qc_total"),
        availability.alias("availability"),
        performance.alias("performance"),
        quality.alias("quality"),
        availability.multiply(performance).multiply(quality).alias("oee"),
        col("last_event_ts"));
  }

  @Override
  public void run(SparkSession spark) throws Exception {
    Dataset<Row> sensor = Streams.readTopic(spark, Schemas.SENSOR);
    Dataset<Row> qc = Streams.readTopic(spark, Schemas.QC);
    Streams.awaitAll(spark, List.of(Streams.startCassandra(transform(sensor, qc), NAME, TABLE, "update")));
  }
}
