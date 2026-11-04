package vn.edu.hcmut.plantstream.spark.jobs;

import static org.apache.spark.sql.functions.array_distinct;
import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.collect_list;
import static org.apache.spark.sql.functions.count;
import static org.apache.spark.sql.functions.expr;
import static org.apache.spark.sql.functions.format_string;
import static org.apache.spark.sql.functions.lit;
import static org.apache.spark.sql.functions.map_from_arrays;
import static org.apache.spark.sql.functions.max;
import static org.apache.spark.sql.functions.sum;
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

/** BR5: one-minute QC defect rates, individual defective bottles and threshold alerts. */
public final class Br5Defects implements Job {
  public static final String NAME = "br5_defects";
  private static final String RATE_TABLE = "defect_rate";
  private static final String BOTTLES_TABLE = "defective_bottles";
  private static final String ALERTS_TABLE = "alerts";
  static final double THRESHOLD = Double.parseDouble(Config.env("DEFECT_RATE_THRESHOLD", "0.05"));

  static Column isDefect() {
    return col("result").isNotNull().and(col("result").notEqual("OK"));
  }

  public static Dataset<Row> defectRates(Dataset<Row> qc) {
    Dataset<Row> minute = qc.withWatermark("ts", Config.WATERMARK)
        .groupBy(col("line"), window(col("ts"), "1 minute"))
        .agg(count(lit(1)).alias("total"),
            sum(when(isDefect(), 1).otherwise(0)).alias("defects"),
            collect_list(when(isDefect(), col("result"))).alias("defect_codes"),
            max(col("ts")).alias("last_event_ts"));
    // Spark collect_list ignores nulls. Remove duplicate codes, then count each code in the original list.
    return minute.withColumn("codes", array_distinct(col("defect_codes")))
        .withColumn("defects_by_type", map_from_arrays(col("codes"),
            expr("transform(codes, code -> size(filter(defect_codes, item -> item = code)))")))
        .select(col("line"), Streams.dayOf("window.start").alias("day"),
            col("window.start").alias("minute_ts"), col("total"), col("defects"),
            col("defects").divide(col("total")).cast("double").alias("defect_rate"),
            col("defects_by_type"), col("last_event_ts"));
  }

  public static Dataset<Row> defectiveBottles(Dataset<Row> qc) {
    return qc.where(isDefect()).select(col("line"), Streams.dayOf("ts").alias("day"),
        col("ts"), col("bottle_id"), col("batch_id"), col("result"), col("score"));
  }

  public static Dataset<Row> defectRateAlerts(Dataset<Row> rates) {
    Column threshold = lit(THRESHOLD);
    return rates.where(col("defect_rate").gt(threshold)).select(
        col("line").alias("target"), col("day"), col("minute_ts").alias("ts"),
        lit("DEFECT_RATE_HIGH").alias("kind"), lit("BR5").alias("br"),
        lit("WARN").alias("severity"),
        format_string("Defect rate %.2f%% exceeded the %.2f%% threshold",
            col("defect_rate").multiply(100.0), threshold.multiply(100.0)).alias("message"),
        col("defect_rate").alias("value"), threshold.alias("threshold"));
  }

  @Override
  public void run(SparkSession spark) throws Exception {
    Dataset<Row> qc = Streams.readTopic(spark, Schemas.QC);
    Dataset<Row> rates = defectRates(qc);
    Streams.awaitAll(spark, List.of(
        Streams.startCassandra(rates, NAME, RATE_TABLE, "update"),
        Streams.startCassandra(defectiveBottles(qc), NAME, BOTTLES_TABLE, "append"),
        Streams.startCassandra(defectRateAlerts(rates), NAME, ALERTS_TABLE, "update")));
  }
}