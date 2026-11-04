package vn.edu.hcmut.plantstream.spark.jobs;

import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.stddev_samp;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.sql.Timestamp;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

class SeedPrepareTest {
  private static SparkSession spark;

  @BeforeAll
  static void startSpark() {
    spark = SparkSession.builder()
        .master("local[2]")
        .appName("SeedPrepareTest")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        // Timestamp.valueOf reads local time in the JVM zone; the session must format in the same zone
        .config("spark.sql.session.timeZone", java.util.TimeZone.getDefault().getID())
        .getOrCreate();
  }

  @AfterAll
  static void stopSpark() {
    spark.stop();
  }

  private static Timestamp ts(String value) {
    return Timestamp.valueOf(value);
  }

  @Test
  void selectsTheMachinesWithTheMostFailures() {
    List<Row> machines = new ArrayList<>();
    for (int id = 1; id <= 5; id++) {
      machines.add(RowFactory.create(id, "model" + id, 10 + id));
    }
    List<Row> failures = new ArrayList<>();
    int[] perMachine = {3, 1, 3, 0, 2};
    for (int id = 1; id <= 5; id++) {
      for (int n = 0; n < perMachine[id - 1]; n++) {
        failures.add(RowFactory.create(ts("2015-0" + (n + 1) + "-01 06:00:00"), id, "comp1"));
      }
    }
    List<SeedPrepare.Selected> selected = SeedPrepare.select(
        spark.createDataFrame(failures, SeedPrepare.FAILURES),
        spark.createDataFrame(machines, SeedPrepare.MACHINE_LIST), 3);

    // 3 failures each for machines 1 and 3 (lower id first), then machine 5 with 2
    assertEquals(List.of(1, 3, 5), selected.stream().map(SeedPrepare.Selected::pdmMachine).toList());
    assertEquals(List.of("L1-MIXER", "L1-FILLER", "L1-CAPPER"),
        selected.stream().map(SeedPrepare.Selected::machineId).toList());
    assertEquals(3L, selected.get(0).failures());
  }

  @Test
  void normalDayKeepsAwayFromFailures() {
    List<LocalDate> failures = List.of(LocalDate.parse("2015-01-05"), LocalDate.parse("2015-01-20"));
    LocalDate day = SeedPrepare.normalDay(failures, LocalDate.parse("2015-01-02"), LocalDate.parse("2015-12-31"), 7);
    // 2015-01-13 is 7 days from the 20th; the 28th is the first day more than 7 days from both
    assertEquals(LocalDate.parse("2015-01-28"), day);
  }

  /** 25 hourly z rows of one machine; z_vibration is {@code vibrationAt(hour)}, the other signals 0. */
  private static Dataset<Row> hourly(java.util.function.IntToDoubleFunction vibrationAt) {
    StructType schema = new StructType()
        .add("machine_id", DataTypes.StringType)
        .add("line", DataTypes.StringType)
        .add("pdm_machine", DataTypes.IntegerType)
        .add("pdm_day", DataTypes.StringType)
        .add("hour", DataTypes.IntegerType)
        .add("z_vibration", DataTypes.DoubleType)
        .add("z_rotate", DataTypes.DoubleType)
        .add("z_pressure", DataTypes.DoubleType)
        .add("z_volt", DataTypes.DoubleType);
    List<Row> rows = new ArrayList<>();
    for (int hour = 0; hour <= 24; hour++) {
      rows.add(RowFactory.create("L1-MIXER", "L1", 17, "2015-02-01", hour, vibrationAt.applyAsDouble(hour), 0.0,
          0.0, 0.0));
    }
    return spark.createDataFrame(rows, schema);
  }

  @Test
  void interpolatesTheHourlyShapeToSeconds() {
    Dataset<Row> seconds = SeedPrepare.perSecond(spark, hourly(h -> h == 1 ? 2.0 : 0.0), 0.5, 0.0);

    assertEquals(86_400, seconds.count());
    // the shape is 0.5 plant standard deviations (0.03 mm/s) per unit of z
    assertEquals(0.45, vibrationAt(seconds, 0), 1e-9);
    assertEquals(0.465, vibrationAt(seconds, 1800), 1e-9);
    assertEquals(0.48, vibrationAt(seconds, 3600), 1e-9);
    assertEquals(0.465, vibrationAt(seconds, 5400), 1e-9);
    Row first = seconds.where(col("second").equalTo(0)).first();
    assertEquals("RUN", first.getAs("state"));
    assertEquals(55.0, (double) first.getAs("temp"), 1e-9);
    assertEquals(12.0, (double) first.getAs("current"), 1e-9);
  }

  private static double vibrationAt(Dataset<Row> seconds, int second) {
    return seconds.where(col("second").equalTo(second)).first().getAs("vibration");
  }

  @Test
  void noiseHasThePlantStandardDeviationAndIsTheSameOnEveryRun() {
    Dataset<Row> first = SeedPrepare.perSecond(spark, hourly(h -> 0.0), 0.5, 1.0);
    Dataset<Row> second = SeedPrepare.perSecond(spark, hourly(h -> 0.0), 0.5, 1.0);

    assertEquals(0, first.except(second).count(), "hashed noise, not random");
    Row sd = first.agg(stddev_samp("vibration"), stddev_samp("temp"), stddev_samp("current")).first();
    assertEquals(0.03, sd.getDouble(0), 0.002);
    assertEquals(1.5, sd.getDouble(1), 0.05);
    assertEquals(0.6, sd.getDouble(2), 0.02);
  }

  @Test
  void maintenanceIsRenamedAndMovedToTheAnchor() {
    Dataset<Row> maint = spark.createDataFrame(List.of(
        RowFactory.create(ts("2015-06-01 06:00:00"), 17, "comp2"),
        RowFactory.create(ts("2015-06-01 06:00:00"), 99, "comp1")), SeedPrepare.MAINT);
    Dataset<Row> days = spark.createDataFrame(List.<Row>of(RowFactory.create(17, "L1-MIXER", "L1", "2015-02-01")),
        SeedPrepare.DAYS);

    List<Row> rows = SeedPrepare.maintenance(maint, days, 100).collectAsList();

    assertEquals(1, rows.size(), "only the selected machines");
    assertEquals("L1-MIXER", rows.get(0).getAs("machine_id"));
    assertEquals("2015-09-09 06:00:00", rows.get(0).getAs("maint_ts"));
    assertEquals("comp2", rows.get(0).getAs("component"));
    assertEquals("PdM machine 17 on 2015-06-01", rows.get(0).getAs("note"));
  }

  @Test
  void preFailureSignatureAveragesTheDayBeforeEachFailure() {
    StructType schema = new StructType()
        .add("datetime", DataTypes.TimestampType)
        .add("machineID", DataTypes.IntegerType)
        .add("z_vibration", DataTypes.DoubleType)
        .add("z_rotate", DataTypes.DoubleType)
        .add("z_pressure", DataTypes.DoubleType)
        .add("z_volt", DataTypes.DoubleType);
    List<Row> z = new ArrayList<>();
    long start = ts("2015-03-01 00:00:00").getTime();
    for (int hour = 0; hour < 48; hour++) {
      // vibration is high only during the 24 hours before the failure at hour 47
      double vibration = hour >= 24 ? 3.0 : 0.0;
      z.add(RowFactory.create(new Timestamp(start + hour * 3_600_000L), 1, vibration, 0.0, 0.0, 0.0));
    }
    Dataset<Row> failures = spark.createDataFrame(List.of(
        RowFactory.create(new Timestamp(start + 47 * 3_600_000L), 1, "comp4")), SeedPrepare.FAILURES);

    Row comp4 = SeedPrepare.preFailure(spark.createDataFrame(z, schema), failures).first();

    assertEquals("comp4", comp4.getAs("failure"));
    assertEquals(1L, (long) comp4.getAs("failures"));
    assertEquals(3.0, (double) comp4.getAs("vibration"), 1e-9);
    assertEquals(0.0, (double) comp4.getAs("volt"), 1e-9);
    assertTrue(comp4.schema().fieldNames().length == 6);
  }
}
