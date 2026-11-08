package vn.edu.hcmut.plantstream.spark.jobs;

import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.date_format;

import java.util.ArrayList;
import java.util.List;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.streaming.StreamingQuery;
import vn.edu.hcmut.plantstream.spark.Job;
import vn.edu.hcmut.plantstream.spark.Schemas;
import vn.edu.hcmut.plantstream.spark.Streams;

/**
 * Writes raw data of all five topics to hourly Parquet (Bronze layer).
 *
 * <p>Used by solution B and for offline KPI recomputation in correctness checks. Path:
 * {@code <PARQUET_ROOT>/<topic>/dt=yyyy-MM-dd/hour=HH/part-*.parquet}.
 */
public final class RawToParquet implements Job {
  public static final String NAME = "raw_to_parquet";

  @Override
  public void run(SparkSession spark) throws Exception {
    List<StreamingQuery> queries = new ArrayList<>();
    for (String topic : Schemas.TOPICS.keySet()) {
      Dataset<Row> df = Streams.readTopic(spark, topic)
          .withColumn("dt", date_format(col("ts"), "yyyy-MM-dd"))
          .withColumn("hour", date_format(col("ts"), "HH"));
      queries.add(Streams.startParquet(df, NAME, topic, "dt", "hour"));
    }
    Streams.awaitAll(spark, queries);
  }
}
