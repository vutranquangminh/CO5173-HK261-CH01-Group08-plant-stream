package vn.edu.hcmut.plantstream.spark.jobs;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.sql.Timestamp;
import java.util.List;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import vn.edu.hcmut.plantstream.spark.Schemas;

class TemplateJobTest {
  private static SparkSession spark;

  @BeforeAll
  static void startSpark() {
    spark = SparkSession.builder()
        .master("local[1]")
        .appName("TemplateJobTest")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate();
  }

  @AfterAll
  static void stopSpark() {
    spark.stop();
  }

  private static Row reading(String ts, long seq, String state, long bottles, double vibration) {
    return RowFactory.create(
        Timestamp.valueOf(ts), "L1", "L1-FILLER", seq, state, bottles, vibration, 55.0, 3.2, 12.0);
  }

  @Test
  void aggregatesOneRowPerMachineMinute() {
    List<Row> readings = List.of(
        reading("2026-10-29 10:00:05", 1, "RUN", 100, 0.4),
        reading("2026-10-29 10:00:06", 2, "RUN", 104, 0.5),
        reading("2026-10-29 10:00:07", 3, "STOP", 104, 0.3),
        reading("2026-10-29 10:01:00", 4, "RUN", 108, 0.4));

    List<Row> minutes = TemplateJob.transform(spark.createDataFrame(readings, Schemas.SENSOR_SCHEMA))
        .orderBy("minute_ts")
        .collectAsList();

    assertEquals(2, minutes.size());
    Row first = minutes.get(0);
    assertEquals("L1-FILLER", first.getAs("machine_id"));
    assertEquals(3, (int) first.getAs("samples"));
    assertEquals(2, (int) first.getAs("run_seconds"));
    assertEquals(4L, (long) first.getAs("bottles"));
    assertEquals(0.4, (double) first.getAs("vibration_avg"), 1e-9);
    assertEquals(Timestamp.valueOf("2026-10-29 10:00:07"), first.getAs("last_event_ts"));
    assertEquals(1, (int) minutes.get(1).getAs("samples"));
  }
}
