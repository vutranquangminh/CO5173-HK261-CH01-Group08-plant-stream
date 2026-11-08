package vn.edu.hcmut.plantstream.spark.jobs;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.sql.Timestamp;
import java.util.List;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import vn.edu.hcmut.plantstream.spark.Schemas;

class GoldDailyTest {
  private static SparkSession spark;

  @BeforeAll
  static void startSpark() {
    spark = SparkSession.builder()
        .master("local[1]")
        .appName("GoldDailyTest")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate();
  }

  @AfterAll
  static void stopSpark() {
    spark.stop();
  }

  private static Row reading(String ts, String state, long bottles) {
    return RowFactory.create(Timestamp.valueOf(ts), "L1", "L1-FILLER", 1L, state, bottles, 0.45, 55.0, 3.2, 12.0);
  }

  private Dataset<Row> sensor() {
    return spark.createDataFrame(List.of(
        reading("2026-10-29 10:00:00", "RUN", 100),
        reading("2026-10-29 10:00:01", "RUN", 104),
        reading("2026-10-29 10:00:02", "STOP", 104),
        reading("2026-10-29 10:00:03", "RUN", 108)), Schemas.SENSOR_SCHEMA);
  }

  @Test
  void machineDailyCountsRunningSecondsStopsAndBottles() {
    Row day = GoldDaily.factMachineDaily(sensor()).collectAsList().get(0);

    assertEquals("L1-FILLER", day.getAs("machine_id"));
    assertEquals(4L, (long) day.getAs("readings"));
    assertEquals(3L, (long) day.getAs("run_seconds"));
    assertEquals(1L, (long) day.getAs("stops"));
    assertEquals(8L, (long) day.getAs("bottles"));
  }

  @Test
  void lineDailyKeepsRunShareWithoutQualityData() {
    Dataset<Row> noQc = spark.createDataFrame(List.of(), Schemas.QC_SCHEMA);

    Row day = GoldDaily.factLineDaily(sensor(), noQc).collectAsList().get(0);

    assertEquals(0.75, (double) day.getAs("run_share"), 1e-9);
    assertNull(day.getAs("bottles_total"));
  }

  @Test
  void materialDailyBalancesReceiptsAndStock() {
    Dataset<Row> erp = spark.createDataFrame(List.of(
        RowFactory.create(Timestamp.valueOf("2026-10-29 08:00:00"), 1L, "SUGAR", 100.0, 600.0, 200.0, 3),
        RowFactory.create(Timestamp.valueOf("2026-10-29 12:00:00"), 2L, "SUGAR", 0.0, 550.0, 200.0, 3),
        RowFactory.create(Timestamp.valueOf("2026-10-29 16:00:00"), 3L, "SUGAR", 50.0, 520.0, 200.0, 3)),
        Schemas.ERP_SCHEMA);

    Row day = GoldDaily.factMaterialDaily(erp).collectAsList().get(0);

    assertEquals(500.0, (double) day.getAs("on_hand_start"), 1e-9);
    assertEquals(150.0, (double) day.getAs("received"), 1e-9);
    assertEquals(520.0, (double) day.getAs("on_hand_end"), 1e-9);
    assertEquals(130.0, (double) day.getAs("consumed"), 1e-9);
  }
}
