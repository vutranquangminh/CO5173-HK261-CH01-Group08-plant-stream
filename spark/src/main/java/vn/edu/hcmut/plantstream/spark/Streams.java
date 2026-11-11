package vn.edu.hcmut.plantstream.spark;

import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.current_timestamp;
import static org.apache.spark.sql.functions.from_json;
import static org.apache.spark.sql.functions.to_date;

import java.util.List;
import java.util.concurrent.TimeoutException;
import org.apache.spark.api.java.function.VoidFunction2;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.streaming.DataStreamWriter;
import org.apache.spark.sql.streaming.StreamingQuery;
import org.apache.spark.sql.streaming.StreamingQueryException;
import org.apache.spark.sql.streaming.Trigger;

/** Kafka source, Cassandra and Parquet sinks, trigger chosen by solution A or B. */
public final class Streams {
  private Streams() {}

  /** Narrow a shared run manifest to each source's actual subscription. */
  public static String startingOffsets(String spec, String... topics) {
    if (spec.equals("earliest") || spec.equals("latest")) return spec;
    try {
      var json=new com.fasterxml.jackson.databind.ObjectMapper();
      var all=json.readTree(spec);
      if (!all.isObject()) throw new IllegalArgumentException("Starting offsets must be an object");
      var selected=json.createObjectNode();
      for(String topic:topics) {
        if(!all.has(topic)) throw new IllegalArgumentException("Starting offsets missing topic "+topic);
        selected.set(topic,all.get(topic));
      }
      return json.writeValueAsString(selected);
    } catch(com.fasterxml.jackson.core.JsonProcessingException ex) {
      throw new IllegalArgumentException("Invalid starting offset manifest",ex);
    }
  }

  /**
   * Streams one topic parsed with its contract schema, plus Kafka metadata.
   *
   * <p>Columns: the schema fields + {@code kafka_ts}, {@code partition}, {@code offset}. Records that fail to parse
   * or lack {@code ts} are dropped ({@code from_json} returns an all-null struct, not null).
   */
  public static Dataset<Row> readTopic(SparkSession spark, String topic) {
    Dataset<Row> raw = spark.readStream()
        .format("kafka")
        .option("kafka.bootstrap.servers", Config.KAFKA_BOOTSTRAP)
        .option("subscribe", topic)
        .option("startingOffsets", startingOffsets(Config.STARTING_OFFSETS, topic))
        .load();
    return raw.select(
            from_json(col("value").cast("string"), Schemas.of(topic)).alias("v"),
            col("timestamp").alias("kafka_ts"),
            col("partition"),
            col("offset"))
        .where(col("v.ts").isNotNull())
        .select("v.*", "kafka_ts", "partition", "offset");
  }

  /** The day column for partition keys, in the plant time zone ({@code spark.sql.session.timeZone}). */
  public static Column dayOf(String tsColumn) {
    return to_date(col(tsColumn));
  }

  /**
   * Adds {@code write_ts}, then upserts a (batch) DataFrame into the Cassandra table of {@code KEYSPACE}.
   *
   * <p>The DataFrame may only contain columns of the table (the connector rejects extra columns).
   */
  public static void writeCassandra(Dataset<Row> df, String table) {
    df.withColumn("write_ts", current_timestamp())
        .write()
        .format("org.apache.spark.sql.cassandra")
        .mode("append")
        .option("keyspace", Config.KEYSPACE)
        .option("table", table)
        .save();
  }

  private static DataStreamWriter<Row> withTrigger(DataStreamWriter<Row> writer) {
    if (Config.isBatch()) {
      return writer.trigger(Trigger.AvailableNow());
    }
    return writer.trigger(Trigger.ProcessingTime(Config.TRIGGER_SECONDS + " seconds"));
  }

  /**
   * Starts a query writing {@code df} to a Cassandra table, checkpointed at
   * {@code checkpoints/<keyspace>/<job>/<table>}.
   *
   * <p>Output mode {@code update} suits windowed aggregates: each micro-batch upserts the windows that changed, and
   * Cassandra keeps the latest value per primary key.
   */
  public static StreamingQuery startCassandra(Dataset<Row> df, String job, String table, String outputMode)
      throws TimeoutException {
    DataStreamWriter<Row> writer = df.writeStream()
        .queryName(job + ":" + table)
        .outputMode(outputMode)
        .foreachBatch((VoidFunction2<Dataset<Row>, Long>) (batch, batchId) -> writeCassandra(batch, table))
        .option("checkpointLocation", Config.checkpointDir(job, table));
    return withTrigger(writer).start();
  }

  /** Appends to Parquet at {@code <PARQUET_ROOT>/<name>/}, partitioned by {@code partitionBy}. */
  public static StreamingQuery startParquet(Dataset<Row> df, String job, String name, String... partitionBy)
      throws TimeoutException {
    DataStreamWriter<Row> writer = df.writeStream()
        .queryName(job + ":" + name)
        .format("parquet")
        .outputMode("append")
        .option("path", Config.PARQUET_ROOT + "/" + name)
        .option("checkpointLocation", Config.checkpointDir(job, name))
        .partitionBy(partitionBy);
    if (Config.isBatch()) {
      return writer.trigger(Trigger.AvailableNow()).start();
    }
    // Writing every 5 seconds creates too many small files, so raw data is flushed every minute.
    return writer.trigger(Trigger.ProcessingTime("60 seconds")).start();
  }

  /** Stream: run until a query fails or is stopped. Batch: wait for every query to drain, then exit. */
  public static void awaitAll(SparkSession spark, List<StreamingQuery> queries) throws StreamingQueryException {
    if (Config.isBatch()) {
      for (StreamingQuery query : queries) {
        query.awaitTermination();
      }
    } else {
      spark.streams().awaitAnyTermination();
    }
  }
}
