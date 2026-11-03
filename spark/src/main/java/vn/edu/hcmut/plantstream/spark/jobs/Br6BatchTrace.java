package vn.edu.hcmut.plantstream.spark.jobs;

import static org.apache.spark.sql.functions.avg;
import static org.apache.spark.sql.functions.coalesce;
import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.count;
import static org.apache.spark.sql.functions.from_json;
import static org.apache.spark.sql.functions.lit;
import static org.apache.spark.sql.functions.map_from_entries;
import static org.apache.spark.sql.functions.row_number;
import static org.apache.spark.sql.functions.sum;
import static org.apache.spark.sql.functions.when;

import java.util.List;
import org.apache.spark.api.java.function.VoidFunction2;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.expressions.Window;
import org.apache.spark.sql.expressions.WindowSpec;
import org.apache.spark.sql.streaming.DataStreamWriter;
import org.apache.spark.sql.streaming.StreamingQuery;
import org.apache.spark.sql.streaming.Trigger;
import vn.edu.hcmut.plantstream.spark.Config;
import vn.edu.hcmut.plantstream.spark.Job;
import vn.edu.hcmut.plantstream.spark.Schemas;
import vn.edu.hcmut.plantstream.spark.Streams;

/** Trace completed MES batches to QC defects, material lots and sensor conditions. */
public final class Br6BatchTrace implements Job {
  public static final String NAME = "br6_batch_trace";
  private static final String TABLE = "batch_trace";

  /** Bounded snapshot of one topic for the batches completed in the current micro-batch. */
  private static Dataset<Row> snapshot(SparkSession spark, String topic) {
    return spark.read().format("kafka")
        .option("kafka.bootstrap.servers", Config.KAFKA_BOOTSTRAP)
        .option("subscribe", topic).option("startingOffsets", "earliest")
        .option("endingOffsets", "latest").load()
        .select(from_json(col("value").cast("string"), Schemas.of(topic)).alias("v"))
        .where(col("v.ts").isNotNull()).select("v.*");
  }

  /** Inclusive start/exclusive end: QC/sensor readings at the closing second belong to the next batch. */
  public static Dataset<Row> traceRows(Dataset<Row> finished, Dataset<Row> qc, Dataset<Row> sensors) {
    WindowSpec latest = Window.partitionBy("batch_id").orderBy(col("ts").desc(), col("seq_no").desc());
    Dataset<Row> batches = finished.where(col("end_ts").isNotNull().and(col("end_ts").gt(col("start_ts"))))
        .withColumn("rn", row_number().over(latest)).where("rn = 1").drop("rn")
        .select("batch_id", "line", "product", "start_ts", "end_ts", "lots");

    Dataset<Row> inspections = qc.dropDuplicates("line", "bottle_id").alias("q")
        .join(batches.alias("b"),
            col("q.batch_id").equalTo(col("b.batch_id"))
                .and(col("q.line").equalTo(col("b.line")))
                .and(col("q.ts").geq(col("b.start_ts")))
                .and(col("q.ts").lt(col("b.end_ts"))))
        .select(col("b.batch_id").alias("batch_id"), col("q.result").alias("result"));
    Dataset<Row> counts = inspections.groupBy("batch_id").agg(
        count(lit(1)).alias("bottles_total"),
        sum(when(col("result").isNotNull().and(col("result").notEqual("OK")), 1).otherwise(0))
            .alias("defects"));

    Dataset<Row> measurements = sensors.dropDuplicates("machine_id", "seq_no").alias("s")
        .join(batches.alias("b"), col("s.line").equalTo(col("b.line"))
            .and(col("s.ts").geq(col("b.start_ts")))
            .and(col("s.ts").lt(col("b.end_ts"))))
        .select(col("b.batch_id").alias("batch_id"), col("s.machine_id"), col("s.vibration"),
            col("s.temp"), col("s.pressure"), col("s.current"));
    Dataset<Row> averages = measurements.groupBy("batch_id").agg(
        avg("vibration").alias("vibration_avg"), avg("temp").alias("temp_avg"),
        avg("pressure").alias("pressure_avg"), avg("current").alias("current_avg"));
    Dataset<Row> worst = measurements.groupBy("batch_id", "machine_id")
        .agg(avg("vibration").alias("machine_vibration"))
        .withColumn("rn", row_number().over(Window.partitionBy("batch_id")
            .orderBy(col("machine_vibration").desc_nulls_last(), col("machine_id"))))
        .where("rn = 1").select("batch_id", "machine_id");

    return batches.alias("b").join(counts.alias("c"), "batch_id", "left")
        .join(averages.alias("a"), "batch_id", "left")
        .join(worst.alias("w"), "batch_id", "left")
        .select(col("batch_id"), col("line"), col("product"), col("start_ts"), col("end_ts"),
            map_from_entries(col("lots")).alias("lots"),
            coalesce(col("bottles_total"), lit(0L)).cast("long").alias("bottles_total"),
            coalesce(col("defects"), lit(0L)).cast("long").alias("defects"),
            when(col("bottles_total").gt(0), col("defects").divide(col("bottles_total")))
                .otherwise(0.0).alias("defect_rate"),
            col("vibration_avg"), col("temp_avg"), col("pressure_avg"), col("current_avg"),
            col("machine_id").alias("worst_machine"));
  }

  @Override
  public void run(SparkSession spark) throws Exception {
    Dataset<Row> finished = Streams.readTopic(spark, Schemas.MES).where(col("end_ts").isNotNull());
    DataStreamWriter<Row> writer = finished.writeStream().queryName(NAME).outputMode("append")
        .foreachBatch((VoidFunction2<Dataset<Row>, Long>) (batch, id) -> {
          if (!batch.isEmpty()) {
            Streams.writeCassandra(traceRows(batch, snapshot(spark, Schemas.QC),
                snapshot(spark, Schemas.SENSOR)), TABLE);
          }
        }).option("checkpointLocation", Config.checkpointDir(NAME, TABLE));
    StreamingQuery query = (Config.isBatch() ? writer.trigger(Trigger.AvailableNow())
        : writer.trigger(Trigger.ProcessingTime(Config.TRIGGER_SECONDS + " seconds"))).start();
    Streams.awaitAll(spark, List.of(query));
  }
}