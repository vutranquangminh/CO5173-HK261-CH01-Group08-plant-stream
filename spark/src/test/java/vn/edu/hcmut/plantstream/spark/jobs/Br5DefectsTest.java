package vn.edu.hcmut.plantstream.spark.jobs;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import vn.edu.hcmut.plantstream.spark.Schemas;

class Br5DefectsTest {
  private static SparkSession spark;

  @BeforeAll
  static void startSpark() {
    spark = SparkSession.builder().master("local[1]").appName("Br5DefectsTest")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.sql.session.timeZone", "UTC").getOrCreate();
  }

  @AfterAll
  static void stopSpark() {
    spark.stop();
  }

  private static Dataset<Row> qc(String... results) {
    List<Row> rows = new ArrayList<>();
    for (int i = 0; i < results.length; i++) {
      rows.add(RowFactory.create(Timestamp.valueOf("2026-11-02 10:00:00"), "L1", (long) i,
          "L1-" + i, "batch-L1", results[i], 0.9));
    }
    return spark.createDataFrame(rows, Schemas.QC_SCHEMA);
  }

  @Test
  void countsDefectsByCodeAndKeepsBottleIdentity() {
    Dataset<Row> input = qc("OK", "CAP", "LABEL", "CAP");
    Row rate = Br5Defects.defectRates(input).collectAsList().get(0);
    assertEquals(4L, (long) rate.getAs("total"));
    assertEquals(3L, (long) rate.getAs("defects"));
    assertEquals(0.75, (double) rate.getAs("defect_rate"), 1e-9);
    assertEquals(Map.of("CAP", 2, "LABEL", 1), rate.getJavaMap(rate.fieldIndex("defects_by_type")));
    assertEquals(3, Br5Defects.defectiveBottles(input).count());
    assertEquals(1, Br5Defects.defectRateAlerts(Br5Defects.defectRates(input)).count());
  }

  @Test
  void allOkProducesNoAlerts() {
    Dataset<Row> input = qc("OK", "OK");
    Row rate = Br5Defects.defectRates(input).collectAsList().get(0);
    assertEquals(0L, (long) rate.getAs("defects"));
    assertEquals(Map.of(), rate.getJavaMap(rate.fieldIndex("defects_by_type")));
    assertEquals(0, Br5Defects.defectiveBottles(input).count());
    assertEquals(0, Br5Defects.defectRateAlerts(Br5Defects.defectRates(input)).count());
  }

  @Test
  void thresholdIsStrictAndAlertUsesMinuteAsKey() {
    Dataset<Row> input = qc("CAP", "OK", "OK", "OK", "OK", "OK", "OK", "OK", "OK", "OK",
        "OK", "OK", "OK", "OK", "OK", "OK", "OK", "OK", "OK", "OK");
    assertEquals(0, Br5Defects.defectRateAlerts(Br5Defects.defectRates(input)).count());
    Row alert = Br5Defects.defectRateAlerts(Br5Defects.defectRates(qc("CAP", "OK")))
        .collectAsList().get(0);
    assertEquals("L1", alert.getAs("target"));
    assertEquals("DEFECT_RATE_HIGH", alert.getAs("kind"));
    assertEquals(Timestamp.valueOf("2026-11-02 10:00:00"), alert.getAs("ts"));
  }
}