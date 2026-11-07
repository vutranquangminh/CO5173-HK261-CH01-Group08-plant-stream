package vn.edu.hcmut.plantstream.spark.jobs;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.sql.Date;
import java.sql.Timestamp;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import org.apache.spark.api.java.function.VoidFunction2;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.catalyst.expressions.GenericRowWithSchema;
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

class Br2StopAlertsTest {
  private static final ZoneId ZONE = ZoneId.of("Asia/Ho_Chi_Minh");
  private static final long START = Timestamp.valueOf("2026-11-02 10:00:00").getTime();
  private static final List<String> MACHINES = List.of("MIXER", "FILLER", "CAPPER", "LABELER");
  /** foreachBatch runs on the driver in local mode, so the batches can be collected here. */
  private static final List<Row> SINK = Collections.synchronizedList(new ArrayList<>());
  private static SparkSession spark;

  @BeforeAll
  static void startSpark() {
    spark = SparkSession.builder()
        .master("local[1]")
        .appName("Br2StopAlertsTest")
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

  private static Row reading(long second, String machine, boolean running, long count) {
    Object[] values = {at(second), "L1", "L1-" + machine, second + 1, running ? "RUN" : "STOP", count, 0.45, 55.0,
        3.2, 12.0};
    return new GenericRowWithSchema(values, Schemas.SENSOR_SCHEMA);
  }

  /** One reading per machine for {@code from..to-1}; {@code stopped} is in STOP and nothing moves while it is. */
  private static List<Row> line(long from, long to, String stopped, long stopFrom, long stopTo, long[] counter) {
    List<Row> rows = new ArrayList<>();
    for (long s = from; s < to; s++) {
      boolean stop = s >= stopFrom && s < stopTo;
      if (!stop) {
        counter[0] += 10;
      }
      for (String machine : MACHINES) {
        rows.add(reading(s, machine, !(stop && machine.equals(stopped)), counter[0]));
      }
    }
    return rows;
  }

  private static List<Row> detect(List<Row> rows, Br2StopAlerts.LineState state) {
    return Br2StopAlerts.detect("L1", rows, state, 10, ZONE);
  }

  private static List<String> kinds(List<Row> alerts) {
    List<String> kinds = new ArrayList<>();
    for (Row alert : alerts) {
      kinds.add(alert.getAs("kind") + "@" + alert.getAs("target"));
    }
    return kinds;
  }

  @Test
  void stopAndResumeOfOneMachine() {
    List<Row> alerts = detect(line(0, 30, "FILLER", 10, 15, new long[1]), new Br2StopAlerts.LineState());

    assertEquals(List.of("MACHINE_STOP@L1-FILLER", "MACHINE_RESUME@L1-FILLER"), kinds(alerts),
        "blocked neighbours with a still counter raise nothing");
    Row stop = alerts.get(0);
    assertEquals(at(10), stop.getAs("ts"));
    assertEquals("WARN", stop.getAs("severity"));
    assertEquals("BR2", stop.getAs("br"));
    assertEquals(Date.valueOf("2026-11-02"), stop.getAs("day"));
    Row resume = alerts.get(1);
    assertEquals(at(15), resume.getAs("ts"));
    assertEquals(5.0, (double) resume.getAs("value"), 1e-9);
  }

  @Test
  void silentJamRaisesOneLineStall() {
    long[] counter = {0};
    List<Row> rows = line(0, 21, null, -1, -1, counter);
    // 21-40 s: every machine reports RUN, the counter stands still
    for (long s = 21; s < 41; s++) {
      for (String machine : MACHINES) {
        rows.add(reading(s, machine, true, counter[0]));
      }
    }
    List<Row> alerts = detect(rows, new Br2StopAlerts.LineState());

    assertEquals(List.of("LINE_STALL@L1"), kinds(alerts));
    Row stall = alerts.get(0);
    // last bottle at 20 s, more than 10 s still at 31 s
    assertEquals(at(31), stall.getAs("ts"));
    assertEquals(11.0, (double) stall.getAs("value"), 1e-9);
    assertEquals(10.0, (double) stall.getAs("threshold"), 1e-9);
    assertEquals("CRITICAL", stall.getAs("severity"));
  }

  /** A still counter for exactly STALL_SECONDS is not a stall, whatever the order of the readings in a second. */
  @Test
  void stillCounterOfExactlyTheThresholdRaisesNothing() {
    long[] counter = {0};
    List<Row> rows = line(0, 21, null, -1, -1, counter);
    // 21-30 s still (10 s), bottles again from 31 s
    for (long s = 21; s < 40; s++) {
      if (s >= 31) {
        counter[0] += 10;
      }
      for (String machine : MACHINES) {
        rows.add(reading(s, machine, true, counter[0]));
      }
    }
    assertTrue(detect(rows, new Br2StopAlerts.LineState()).isEmpty());
  }

  @Test
  void stateCarriesAcrossMicroBatchesAndReplaysAreSkipped() {
    long[] counter = {0};
    Br2StopAlerts.LineState state = new Br2StopAlerts.LineState();
    List<Row> first = line(0, 10, null, -1, -1, counter);
    assertTrue(detect(first, state).isEmpty());

    List<Row> second = new ArrayList<>(first.subList(first.size() - 4, first.size()));
    second.addAll(line(10, 14, "CAPPER", 10, 20, counter));
    assertEquals(List.of("MACHINE_STOP@L1-CAPPER"), kinds(detect(second, state)));
    assertTrue(detect(second, state).isEmpty(), "the same readings again raise nothing");
  }

  @Test
  void runsOnADataset() {
    Dataset<Row> sensor = spark.createDataFrame(line(0, 30, "FILLER", 10, 15, new long[1]), Schemas.SENSOR_SCHEMA);
    List<Row> alerts = Br2StopAlerts.transform(sensor, 10).orderBy("ts").collectAsList();

    assertEquals(List.of("MACHINE_STOP@L1-FILLER", "MACHINE_RESUME@L1-FILLER"), kinds(alerts));
    assertEquals(List.of(Br2StopAlerts.ALERT_SCHEMA.fieldNames()),
        List.of(Br2StopAlerts.transform(sensor, 10).columns()));
  }

  /**
   * The plan is valid in append mode and alerts leave in the micro-batch of their reading. Checkpoints need
   * Hadoop's winutils.exe on Windows, so this runs in Docker ({@code make test}) and CI only.
   */
  @Test
  @DisabledOnOs(OS.WINDOWS)
  void runsAsAStreamingQuery(@TempDir Path checkpoint) throws Exception {
    MemoryStream<Row> sensor = MemoryStream.apply(Encoders.row(Schemas.SENSOR_SCHEMA), spark.sqlContext());
    SINK.clear();
    StreamingQuery query = Br2StopAlerts.transform(sensor.toDF(), 10).writeStream()
        .outputMode("append")
        .option("checkpointLocation", checkpoint.toString())
        .foreachBatch((VoidFunction2<Dataset<Row>, Long>) (batch, id) -> SINK.addAll(batch.collectAsList()))
        .start();
    long[] counter = {0};
    sensor.addData(seq(line(0, 12, "FILLER", 10, 20, counter)));
    query.processAllAvailable();
    assertEquals(List.of("MACHINE_STOP@L1-FILLER"), kinds(new ArrayList<>(SINK)));
    sensor.addData(seq(line(12, 25, "FILLER", 10, 20, counter)));
    query.processAllAvailable();
    query.stop();

    assertEquals(List.of("MACHINE_STOP@L1-FILLER", "MACHINE_RESUME@L1-FILLER"), kinds(new ArrayList<>(SINK)));
    assertEquals(10.0, (double) SINK.get(1).getAs("value"), 1e-9, "stop start remembered across batches");
  }

  private static scala.collection.Seq<Row> seq(List<Row> rows) {
    return JavaConverters.asScalaBufferConverter(rows).asScala().toSeq();
  }
}
