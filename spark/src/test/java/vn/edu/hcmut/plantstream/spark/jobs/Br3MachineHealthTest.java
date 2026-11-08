package vn.edu.hcmut.plantstream.spark.jobs;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.sql.Timestamp;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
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

class Br3MachineHealthTest {
  private static final StructType BASELINE = new StructType()
      .add("machine_id", DataTypes.StringType)
      .add("vibration_mean", DataTypes.DoubleType)
      .add("vibration_std", DataTypes.DoubleType)
      .add("temp_mean", DataTypes.DoubleType)
      .add("temp_std", DataTypes.DoubleType)
      .add("current_mean", DataTypes.DoubleType)
      .add("current_std", DataTypes.DoubleType);

  private static SparkSession spark;

  @BeforeAll
  static void startSpark() {
    spark = SparkSession.builder()
        .master("local[1]")
        .appName("Br3MachineHealthTest")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate();
  }

  @AfterAll
  static void stopSpark() {
    spark.stop();
  }

  private static Row reading(String machine, String ts, String state, double vibration, double temp, double current) {
    return RowFactory.create(Timestamp.valueOf(ts), "L1", machine, 1L, state, 0L, vibration, temp, 3.2, current);
  }

  private static Row baselineRow(String machine) {
    return RowFactory.create(machine, 0.45, 0.03, 55.0, 1.5, 12.0, 0.6);
  }

  @Test
  void healthFallsWithTheLargestZScoreAndIgnoresStoppedReadings() {
    Dataset<Row> sensor = spark.createDataFrame(List.of(
        reading("L1-MIXER", "2026-10-29 10:00:01", "RUN", 0.45, 55.0, 12.0),
        reading("L1-MIXER", "2026-10-29 10:00:02", "RUN", 0.45, 55.0, 12.0),
        reading("L1-CAPPER", "2026-10-29 10:00:01", "RUN", 0.54, 55.0, 12.0),
        reading("L1-CAPPER", "2026-10-29 10:00:02", "RUN", 0.54, 55.0, 12.0),
        reading("L1-CAPPER", "2026-10-29 10:00:03", "STOP", 0.05, 35.0, 0.5)), Schemas.SENSOR_SCHEMA);
    Dataset<Row> baseline = spark.createDataFrame(
        List.of(baselineRow("L1-MIXER"), baselineRow("L1-CAPPER")), BASELINE);

    Map<String, Row> byMachine = new HashMap<>();
    for (Row row : Br3MachineHealth.transform(sensor, baseline, 10.0).collectAsList()) {
      byMachine.put(row.getAs("machine_id"), row);
    }

    assertEquals(2, byMachine.size());
    assertEquals(100.0, (double) byMachine.get("L1-MIXER").getAs("health"), 1e-9);
    Row capper = byMachine.get("L1-CAPPER");
    assertEquals(3.0, (double) capper.getAs("z_vibration"), 1e-9);
    assertEquals(3.0, (double) capper.getAs("z_max"), 1e-9);
    assertEquals(70.0, (double) capper.getAs("health"), 1e-9);
    assertEquals(Timestamp.valueOf("2026-10-29 10:00:02"), capper.getAs("last_event_ts"));
  }

  @Test
  void baselineUsesRunningReadingsOnly() {
    Dataset<Row> readings = spark.createDataFrame(List.of(
        reading("L1-FILLER", "2026-10-29 10:00:01", "RUN", 0.40, 54.0, 11.0),
        reading("L1-FILLER", "2026-10-29 10:00:02", "RUN", 0.50, 56.0, 13.0),
        reading("L1-FILLER", "2026-10-29 10:00:03", "STOP", 0.00, 30.0, 0.0)), Schemas.SENSOR_SCHEMA);

    Row row = Br3Baseline.baseline(readings, "raw").collectAsList().get(0);

    assertEquals(0.45, (double) row.getAs("vibration_mean"), 1e-9);
    assertEquals(Math.sqrt(0.005), (double) row.getAs("vibration_std"), 1e-9);
    assertEquals(55.0, (double) row.getAs("temp_mean"), 1e-9);
    assertEquals("raw", row.getAs("source"));
  }
}
