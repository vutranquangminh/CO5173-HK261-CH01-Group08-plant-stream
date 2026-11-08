package vn.edu.hcmut.plantstream.spark.jobs;

import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.lit;
import static org.apache.spark.sql.functions.when;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import vn.edu.hcmut.plantstream.spark.Schemas;

class CorrectnessCheckTest {
  private static final long START = Timestamp.valueOf("2026-11-02 10:00:00").getTime();
  private static final List<String> MACHINES = List.of("MIXER", "FILLER", "CAPPER", "LABELER");
  private static SparkSession spark;

  @BeforeAll
  static void startSpark() {
    spark = SparkSession.builder()
        .master("local[2]")
        .appName("CorrectnessCheckTest")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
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

  /**
   * Seconds {@code from..to-1} of line L1; {@code stopped} is in STOP during {@code stopFrom..stopTo-1} and nothing
   * moves, and nothing moves during {@code jamFrom..jamTo-1} either although every machine reports RUN.
   */
  private static List<Row> line(long to, String stopped, long stopFrom, long stopTo, long jamFrom, long jamTo) {
    List<Row> rows = new ArrayList<>();
    long counter = 0;
    for (long s = 0; s < to; s++) {
      boolean stop = s >= stopFrom && s < stopTo;
      boolean jam = s >= jamFrom && s < jamTo;
      if (!stop && !jam) {
        counter += 10;
      }
      for (String machine : MACHINES) {
        boolean running = !(stop && machine.equals(stopped));
        rows.add(RowFactory.create(at(s), "L1", "L1-" + machine, s + 1, running ? "RUN" : "STOP", counter, 0.45,
            55.0, 3.2, 12.0));
      }
    }
    return rows;
  }

  private static Dataset<Row> sensor(List<Row> rows) {
    return spark.createDataFrame(rows, Schemas.SENSOR_SCHEMA);
  }

  private static Dataset<Row> noQc() {
    return spark.createDataFrame(List.of(), Schemas.QC_SCHEMA);
  }

  @Test
  void completenessCountsMissingAndDuplicateSequenceNumbers() {
    StructType observedSchema = new StructType().add("key", DataTypes.StringType).add("seq_no", DataTypes.LongType);
    Dataset<Row> observed = spark.createDataFrame(List.of(
        RowFactory.create("L1-MIXER", 1L), RowFactory.create("L1-MIXER", 2L), RowFactory.create("L1-MIXER", 2L),
        RowFactory.create("L1-MIXER", 4L), RowFactory.create("L1-MIXER", 5L),
        RowFactory.create("L1-MIXER", 99L)), observedSchema);
    Dataset<Row> ranges = spark.createDataFrame(List.of(
        RowFactory.create("sensor-readings", "L1-MIXER", 1L, 5L),
        RowFactory.create("sensor-readings", "L1-FILLER", 1L, 5L)), CorrectnessCheck.RANGES);

    Map<String, Row> byKey = CorrectnessCheck.completeness(observed, ranges).collectAsList().stream()
        .collect(Collectors.toMap(r -> r.getString(0), r -> r));

    Row mixer = byKey.get("L1-MIXER");
    assertEquals(5L, mixer.<Long>getAs("expected"));
    assertEquals(4L, mixer.<Long>getAs("received"), "seq 99 belongs to another run");
    assertEquals(1L, mixer.<Long>getAs("missing"), "seq 3");
    assertEquals(1L, mixer.<Long>getAs("duplicates"), "seq 2 twice");
    assertEquals(5L, byKey.get("L1-FILLER").<Long>getAs("missing"), "nothing arrived");
  }

  @Test
  void oeeOracleMatchesTheBr1Definitions() {
    List<Row> minutes = CorrectnessCheck.oeeOracle(sensor(line(120, "FILLER", 70, 80, 100, 110)), noQc(), 10)
        .orderBy("minute_ts").collectAsList();

    assertEquals(2, minutes.size());
    // the first minute has no earlier reading: its first second is the baseline, as in BR1
    assertEquals(590L, minutes.get(0).<Long>getAs("bottles_total"));
    Row second = minutes.get(1);
    assertEquals(60, (int) second.getAs("planned_seconds"));
    assertEquals(50, (int) second.getAs("run_seconds"), "FILLER stopped 10 s");
    assertEquals(400L, second.<Long>getAs("bottles_total"), "10 s stop and 10 s jam without bottles");
    assertEquals(50.0 / 60, (double) second.getAs("availability"), 1e-12);
    assertEquals(400.0 / 500, (double) second.getAs("performance"), 1e-12);
    assertEquals(1.0, (double) second.getAs("quality"), 1e-12);
  }

  private static List<String> alerts(Dataset<Row> alerts) {
    return alerts.orderBy("ts", "kind").collectAsList().stream()
        .map(r -> r.getString(2) + "@" + r.getString(0) + "+" + (r.getTimestamp(1).getTime() - START) / 1000
            + (r.isNullAt(3) ? "" : "=" + r.getDouble(3)))
        .toList();
  }

  @Test
  void alertOracleMatchesTheBr2Rules() {
    // FILLER stops 10-14 s; line jams 30-40 s (11 s still) and 60-69 s (exactly 10 s, no alert)
    List<Row> rows = line(90, "FILLER", 10, 15, 30, 41);
    List<Row> second = line(90, null, -1, -1, 60, 70);
    // splice the second jam into the same line: counters of the first list, still during 60-69 s
    List<Row> merged = new ArrayList<>(rows.subList(0, 60 * 4));
    long counter = rows.get(60 * 4 - 1).getLong(5);
    for (long s = 60; s < 90; s++) {
      if (s >= 70) {
        counter += 10;
      }
      for (String machine : MACHINES) {
        merged.add(RowFactory.create(at(s), "L1", "L1-" + machine, s + 1, "RUN", counter, 0.45, 55.0, 3.2, 12.0));
      }
    }
    assertEquals(second.size(), merged.size());

    assertEquals(List.of(
            "MACHINE_STOP@L1-FILLER+10",
            "MACHINE_RESUME@L1-FILLER+15=5.0",
            "LINE_STALL@L1+40=11.0"),
        alerts(CorrectnessCheck.alertOracle(sensor(merged), 10)));
  }

  @Test
  void identicalResultsPassAndADifferenceFails() {
    Dataset<Row> oracle = CorrectnessCheck.oeeOracle(sensor(line(120, "FILLER", 70, 80, -1, -1)), noQc(), 10)
        .cache();
    assertTrue(CorrectnessCheck.compareOee(oracle, oracle).stream().allMatch(CorrectnessCheck.Metric::pass));

    Dataset<Row> wrong = oracle.withColumn("bottles_total",
        when(col("minute_ts").equalTo(lit(at(60))), col("bottles_total").plus(1)).otherwise(col("bottles_total")));
    List<CorrectnessCheck.Metric> metrics = CorrectnessCheck.compareOee(oracle, wrong);
    assertFalse(metrics.stream().filter(m -> m.metric().equals("br1_count_mismatch")).findFirst().get().pass());

    Dataset<Row> alerts = CorrectnessCheck.alertOracle(sensor(line(60, "FILLER", 10, 15, -1, -1)), 10).cache();
    assertTrue(CorrectnessCheck.compareAlerts(alerts, alerts).stream().allMatch(CorrectnessCheck.Metric::pass));
    List<CorrectnessCheck.Metric> missingOne = CorrectnessCheck.compareAlerts(alerts,
        alerts.where(col("kind").notEqual("MACHINE_RESUME")));
    assertFalse(missingOne.stream().filter(m -> m.metric().equals("br2_machine_resume_missing")).findFirst().get()
        .pass());
  }
}
