package vn.edu.hcmut.plantstream.spark.jobs;

import static org.apache.spark.sql.functions.avg;
import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.count;
import static org.apache.spark.sql.functions.date_format;
import static org.apache.spark.sql.functions.dayofweek;
import static org.apache.spark.sql.functions.first;
import static org.apache.spark.sql.functions.greatest;
import static org.apache.spark.sql.functions.lag;
import static org.apache.spark.sql.functions.lit;
import static org.apache.spark.sql.functions.max_by;
import static org.apache.spark.sql.functions.min_by;
import static org.apache.spark.sql.functions.substring_index;
import static org.apache.spark.sql.functions.sum;
import static org.apache.spark.sql.functions.to_date;
import static org.apache.spark.sql.functions.weekofyear;
import static org.apache.spark.sql.functions.when;

import java.util.List;
import org.apache.hadoop.fs.Path;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.expressions.Window;
import org.apache.spark.sql.expressions.WindowSpec;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import vn.edu.hcmut.plantstream.spark.Config;
import vn.edu.hcmut.plantstream.spark.Job;
import vn.edu.hcmut.plantstream.spark.Schemas;

/**
 * Gold layer: daily star schema built from the raw Parquet (Bronze).
 *
 * <p>Batch job, re-runnable for a date range ({@code GOLD_FROM}, {@code GOLD_TO} as {@code yyyy-MM-dd}; default all
 * dates). Writes Parquet under {@code GOLD_ROOT} (default {@code ./data/gold}): dimensions {@code dim_machine},
 * {@code dim_material}, {@code dim_date} are rewritten; facts {@code fact_machine_daily}, {@code fact_line_daily},
 * {@code fact_material_daily} are partitioned by {@code date} and only the dates in range are replaced.
 *
 * <p>Material consumption assumes each {@code erp-inventory} record reports {@code qty_received} since the previous
 * record and {@code qty_on_hand} after it: {@code consumed = (first on hand - first received) + received - last on
 * hand}.
 */
public final class GoldDaily implements Job {
  public static final String NAME = "gold_daily";
  static final String GOLD_ROOT = Config.env("GOLD_ROOT", "./data/gold");
  /** Rated line speed in bottles per second (36,000 bottles per hour, slide 3 of the presentation). */
  static final double RATED_SPEED = Double.parseDouble(Config.env("RATED_SPEED", "10"));

  /** Raw Parquet of a topic within the date range; empty (with the contract schema) when nothing landed yet. */
  static Dataset<Row> bronze(SparkSession spark, String topic, String from, String to) throws Exception {
    StructType schema = Schemas.of(topic)
        .add("kafka_ts", DataTypes.TimestampType)
        .add("partition", DataTypes.IntegerType)
        .add("offset", DataTypes.LongType)
        .add("dt", DataTypes.StringType)
        .add("hour", DataTypes.StringType);
    Path path = new Path(Config.PARQUET_ROOT + "/" + topic);
    Dataset<Row> raw = path.getFileSystem(spark.sparkContext().hadoopConfiguration()).exists(path)
        ? spark.read().schema(schema).parquet(path.toString())
        : spark.createDataFrame(List.of(), schema);
    if (!from.isEmpty()) {
      raw = raw.where(col("dt").geq(from));
    }
    if (!to.isEmpty()) {
      raw = raw.where(col("dt").leq(to));
    }
    return raw;
  }

  public static Dataset<Row> dimMachine(Dataset<Row> sensor) {
    return sensor.groupBy("machine_id")
        .agg(first("line").alias("line"))
        .withColumn("machine_type", substring_index(col("machine_id"), "-", -1))
        .withColumn("rated_line_speed", lit(RATED_SPEED));
  }

  /** Per machine and day: running seconds, RUN to STOP transitions, bottles (sum of counter increases), averages. */
  public static Dataset<Row> factMachineDaily(Dataset<Row> sensor) {
    WindowSpec byMachine = Window.partitionBy("machine_id").orderBy("ts");
    Column delta = when(lag("bottle_count", 1).over(byMachine).isNull(), lit(0L))
        .otherwise(greatest(lit(0L), col("bottle_count").minus(lag("bottle_count", 1).over(byMachine))));
    Column stop = when(col("state").equalTo("STOP").and(lag("state", 1).over(byMachine).equalTo("RUN")), 1)
        .otherwise(0);
    return sensor.withColumn("date", to_date(col("ts")))
        .withColumn("delta", delta)
        .withColumn("stop", stop)
        .groupBy("date", "machine_id")
        .agg(
            first("line").alias("line"),
            count(lit(1)).alias("readings"),
            sum(when(col("state").equalTo("RUN"), 1).otherwise(0)).alias("run_seconds"),
            sum("stop").alias("stops"),
            sum("delta").alias("bottles"),
            avg("vibration").alias("vibration_avg"),
            avg("temp").alias("temp_avg"),
            avg("current").alias("current_avg"));
  }

  /** Per line and day: share of running readings, and bottle counts from the quality checks when present. */
  public static Dataset<Row> factLineDaily(Dataset<Row> sensor, Dataset<Row> qc) {
    Dataset<Row> running = sensor.withColumn("date", to_date(col("ts")))
        .groupBy("date", "line")
        .agg(avg(when(col("state").equalTo("RUN"), 1.0).otherwise(0.0)).alias("run_share"));
    Dataset<Row> quality = qc.withColumn("date", to_date(col("ts")))
        .groupBy("date", "line")
        .agg(
            count(lit(1)).alias("bottles_total"),
            sum(when(col("result").equalTo("OK"), 1).otherwise(0)).alias("bottles_ok"));
    return running.join(quality, running.col("date").equalTo(quality.col("date"))
            .and(running.col("line").equalTo(quality.col("line"))), "left")
        .select(
            running.col("date"),
            running.col("line"),
            col("run_share"),
            col("bottles_total"),
            col("bottles_ok"),
            col("bottles_total").minus(col("bottles_ok")).alias("bottles_defective"),
            col("bottles_total").minus(col("bottles_ok")).divide(col("bottles_total")).alias("defect_rate"));
  }

  public static Dataset<Row> dimMaterial(Dataset<Row> erp) {
    return erp.groupBy("material")
        .agg(
            max_by(col("lead_time_days"), col("ts")).alias("lead_time_days"),
            max_by(col("reorder_point"), col("ts")).alias("reorder_point"));
  }

  public static Dataset<Row> factMaterialDaily(Dataset<Row> erp) {
    return erp.withColumn("date", to_date(col("ts")))
        .groupBy("date", "material")
        .agg(
            min_by(col("qty_on_hand").minus(col("qty_received")), col("ts")).alias("on_hand_start"),
            sum("qty_received").alias("received"),
            max_by(col("qty_on_hand"), col("ts")).alias("on_hand_end"))
        .withColumn("consumed", col("on_hand_start").plus(col("received")).minus(col("on_hand_end")));
  }

  public static Dataset<Row> dimDate(Dataset<Row> dates) {
    return dates.select("date").distinct()
        .withColumn("weekday", date_format(col("date"), "EEEE"))
        .withColumn("week", weekofyear(col("date")))
        .withColumn("is_weekend", dayofweek(col("date")).isin(1, 7));
  }

  private static long write(Dataset<Row> df, String table, boolean partitionedByDate) {
    Dataset<Row> cached = df.cache();
    long rows = cached.count();
    if (partitionedByDate) {
      cached.write().mode("overwrite").partitionBy("date").parquet(GOLD_ROOT + "/" + table);
    } else {
      cached.write().mode("overwrite").parquet(GOLD_ROOT + "/" + table);
    }
    System.out.printf("%s: %s %d rows%n", NAME, table, rows);
    return rows;
  }

  @Override
  public void run(SparkSession spark) throws Exception {
    // Overwrite only the date partitions present in the output, so a date range can be rebuilt alone.
    spark.conf().set("spark.sql.sources.partitionOverwriteMode", "dynamic");
    String from = Config.env("GOLD_FROM", "");
    String to = Config.env("GOLD_TO", "");
    Dataset<Row> sensor = bronze(spark, Schemas.SENSOR, from, to).cache();
    if (sensor.isEmpty()) {
      throw new IllegalStateException(NAME + ": no raw sensor-readings in range; run raw_to_parquet first");
    }
    Dataset<Row> qc = bronze(spark, Schemas.QC, from, to);
    Dataset<Row> erp = bronze(spark, Schemas.ERP, from, to);

    write(dimMachine(sensor), "dim_machine", false);
    Dataset<Row> machineDaily = factMachineDaily(sensor);
    write(machineDaily, "fact_machine_daily", true);
    write(factLineDaily(sensor, qc), "fact_line_daily", true);
    write(dimMaterial(erp), "dim_material", false);
    write(factMaterialDaily(erp), "fact_material_daily", true);
    write(dimDate(machineDaily), "dim_date", false);
  }
}
