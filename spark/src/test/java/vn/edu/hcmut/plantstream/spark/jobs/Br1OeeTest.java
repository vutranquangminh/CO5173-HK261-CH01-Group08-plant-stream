package vn.edu.hcmut.plantstream.spark.jobs;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.nio.file.Path;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.spark.api.java.function.VoidFunction2;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.execution.streaming.MemoryStream;
import org.apache.spark.sql.streaming.StreamingQuery;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.api.io.TempDir;
import scala.collection.JavaConverters;
import vn.edu.hcmut.plantstream.spark.Schemas;

class Br1OeeTest {
  private static final long START = Timestamp.valueOf("2026-11-02 10:00:00").getTime();
  /** foreachBatch runs on the driver in local mode, so the batches can be collected here. */
  private static final List<Row> SINK = Collections.synchronizedList(new ArrayList<>());
  private static SparkSession spark;

  @BeforeAll
  static void startSpark() {
    spark = SparkSession.builder()
        .master("local[1]")
        .appName("Br1OeeTest")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate();
  }

  @AfterAll
  static void stopSpark() {
    spark.stop();
  }

  private static Timestamp at(long second) {
    return new Timestamp(START + second * 1000);
  }

  private static Row reading(long second, String machine, String state, long count) {
    return RowFactory.create(at(second), "L1", "L1-" + machine, second + 1, state, count, 0.45, 55.0, 3.2, 12.0);
  }

  private static Row inspection(long second, long n, String result) {
    return RowFactory.create(at(second), "L1", n, "L1-" + n, "L1-20261102T100000", result, 0.95);
  }

  /**
   * Seconds {@code from..to-1} of a line with a FILLER and a LABELER; the FILLER is in STOP during
   * {@code stopFrom..stopTo-1} and the line then makes no bottle. Running seconds make 10 bottles each.
   */
  private static List<Row> line(long from, long to, long stopFrom, long stopTo, long[] counter) {
    List<Row> rows = new ArrayList<>();
    for (long s = from; s < to; s++) {
      boolean stopped = s >= stopFrom && s < stopTo;
      if (!stopped) {
        counter[0] += 10;
      }
      rows.add(reading(s, "FILLER", stopped ? "STOP" : "RUN", counter[0]));
      rows.add(reading(s, "LABELER", "RUN", counter[0]));
    }
    return rows;
  }

  private static List<Row> oee(List<Row> sensor, List<Row> qc) {
    return Br1Oee.transform(
            spark.createDataFrame(sensor, Schemas.SENSOR_SCHEMA),
            spark.createDataFrame(qc, Schemas.QC_SCHEMA))
        .orderBy("minute_ts")
        .collectAsList();
  }

  @Test
  void countsEveryBottleAcrossTheMinuteBoundary() {
    long[] counter = {0};
    List<Row> minutes = oee(line(0, 120, -1, -1, counter), List.of());

    assertEquals(2, minutes.size(), "no extra minute from the shifted last reading");
    Row second = minutes.get(1);
    assertEquals(at(60), second.getAs("minute_ts"));
    // 10:00:59 -> 10:01:59 is 60 seconds of 10 bottles; max - min inside the minute would give 590
    assertEquals(600L, (long) second.getAs("bottles_total"));
    assertEquals(60, (int) second.getAs("planned_seconds"));
    assertEquals(60, (int) second.getAs("run_seconds"));
    assertEquals(1.0, (double) second.getAs("availability"), 1e-9);
    assertEquals(1.0, (double) second.getAs("performance"), 1e-9);
    assertEquals(at(119), second.getAs("last_event_ts"));
    // the first minute has no reading before it: its first second is the baseline
    assertEquals(590L, (long) minutes.get(0).getAs("bottles_total"));
  }

  @Test
  void stoppedMachineCostsAvailabilityNotPerformance() {
    long[] counter = {0};
    List<Row> minutes = oee(line(0, 120, 70, 80, counter), List.of());

    Row second = minutes.get(1);
    assertEquals(50, (int) second.getAs("run_seconds"));
    assertEquals(500L, (long) second.getAs("bottles_total"));
    assertEquals(50.0 / 60, (double) second.getAs("availability"), 1e-9);
    assertEquals(1.0, (double) second.getAs("performance"), 1e-9);
    assertEquals(50.0 / 60, (double) second.getAs("oee"), 1e-9);
  }

  @Test
  void qualityComesFromInspections() {
    long[] counter = {0};
    List<Row> qc = new ArrayList<>();
    for (long n = 1; n <= 100; n++) {
      qc.add(inspection(60 + (n % 60), n, n <= 2 ? "FILL" : "OK"));
    }
    List<Row> minutes = oee(line(0, 120, 70, 80, counter), qc);

    Row first = minutes.get(0);
    assertEquals(0L, (long) first.getAs("qc_total"));
    assertEquals(1.0, (double) first.getAs("quality"), 1e-9, "no inspection yet");
    Row second = minutes.get(1);
    assertEquals(100L, (long) second.getAs("qc_total"));
    assertEquals(98L, (long) second.getAs("bottles_ok"));
    assertEquals(0.98, (double) second.getAs("quality"), 1e-9);
    assertEquals(50.0 / 60 * 1.0 * 0.98, (double) second.getAs("oee"), 1e-9);
  }

  @Test
  void silentJamIsAPerformanceLoss() {
    long[] counter = {0};
    List<Row> rows = line(0, 60, -1, -1, counter);
    // 10:01:00-10:01:59: every machine reports RUN, but the counter moves only in the first 40 seconds
    for (long s = 60; s < 120; s++) {
      if (s < 100) {
        counter[0] += 10;
      }
      rows.add(reading(s, "FILLER", "RUN", counter[0]));
      rows.add(reading(s, "LABELER", "RUN", counter[0]));
    }
    Row second = oee(rows, List.of()).get(1);
    assertEquals(1.0, (double) second.getAs("availability"), 1e-9);
    assertEquals(400.0 / 600, (double) second.getAs("performance"), 1e-9);
  }

  /**
   * The streaming plan is valid in update mode and the window state carries across micro-batches. Checkpoints
   * need Hadoop's winutils.exe on Windows, so this runs in Docker ({@code make test}) and CI only.
   */
  @Test
  @DisabledOnOs(OS.WINDOWS)
  void runsAsAStreamingQuery(@TempDir Path checkpoint) throws Exception {
    MemoryStream<Row> sensor = MemoryStream.apply(Encoders.row(Schemas.SENSOR_SCHEMA), spark.sqlContext());
    MemoryStream<Row> qc = MemoryStream.apply(Encoders.row(Schemas.QC_SCHEMA), spark.sqlContext());
    SINK.clear();
    StreamingQuery query = Br1Oee.transform(sensor.toDF(), qc.toDF()).writeStream()
        .outputMode("update")
        .option("checkpointLocation", checkpoint.toString())
        .foreachBatch((VoidFunction2<Dataset<Row>, Long>) (batch, id) -> SINK.addAll(batch.collectAsList()))
        .start();
    long[] counter = {0};
    sensor.addData(seq(line(0, 60, -1, -1, counter)));
    query.processAllAvailable();
    sensor.addData(seq(line(60, 120, 70, 80, counter)));
    qc.addData(seq(List.of(inspection(65, 1, "OK"), inspection(66, 2, "CAP"))));
    query.processAllAvailable();
    query.stop();

    Map<Timestamp, Row> latest = new HashMap<>();
    for (Row row : SINK) {
      latest.put(row.getAs("minute_ts"), row);
    }
    Row second = latest.get(at(60));
    assertEquals(500L, (long) second.getAs("bottles_total"), "the 10:00:59 reading came in the first batch");
    assertEquals(50, (int) second.getAs("run_seconds"));
    assertEquals(0.5, (double) second.getAs("quality"), 1e-9);
  }

  private static scala.collection.Seq<Row> seq(List<Row> rows) {
    return JavaConverters.asScalaBufferConverter(rows).asScala().toSeq();
  }

  @Test
  void currentMinuteUsesTheSecondsSoFar() {
    long[] counter = {0};
    List<Row> minutes = oee(line(0, 90, 80, 85, counter), List.of());

    Row partial = minutes.get(1);
    assertEquals(30, (int) partial.getAs("planned_seconds"));
    assertEquals(25, (int) partial.getAs("run_seconds"));
    assertEquals(25.0 / 30, (double) partial.getAs("availability"), 1e-9);
  }
}
