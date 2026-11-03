package vn.edu.hcmut.plantstream.spark.jobs;

import static org.junit.jupiter.api.Assertions.assertEquals;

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

class Br5DefectsTest {
  private static SparkSession spark;

  @BeforeAll
  static void start() {
    spark = SparkSession.builder().master("local[1]").appName("Br5DefectsTest")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.sql.session.timeZone", "UTC").getOrCreate();
  }

  @AfterAll
  static void stop() {
    spark.stop();
  }

  private Dataset<Row> inspections() {
    Timestamp ts = Timestamp.valueOf("2026-11-02 10:00:05");
    return spark.createDataFrame(List.of(
        RowFactory.create(ts, "L1", 1L, "b1", "batch", "OK", 0.99),
        RowFactory.create(ts, "L1", 2L, "b2", "batch", "CAP", 0.25),
        RowFactory.create(ts, "L1", 3L, "b3", "batch", "CAP", 0.25),
        RowFactory.create(ts, "L1", 4L, "b4", "batch", "LABEL", 0.25)), Schemas.QC_SCHEMA);
  }

  @Test
  void countsCodesAndProducesAlerts() {
    Dataset<Row> qc = inspections();
    Row rate = Br5Defects.defectRates(qc).first();
    assertEquals(4L, ((Number) rate.getAs("total")).longValue());
    assertEquals(3L, ((Number) rate.getAs("defects")).longValue());
    assertEquals(0.75, (Double) rate.getAs("defect_rate"));
    scala.collection.Map<String, Integer> codes = rate.getAs("defects_by_type");
    assertEquals(2L, ((Number) codes.apply("CAP")).longValue());
    assertEquals(1L, ((Number) codes.apply("LABEL")).longValue());
    assertEquals(3L, Br5Defects.defectiveBottles(qc).count());
    Row alert = Br5Defects.alerts(Br5Defects.defectRates(qc)).first();
    assertEquals("DEFECT_RATE_HIGH", alert.getAs("kind"));
    assertEquals("L1", alert.getAs("target"));
  }

  @Test
  void noDefectsMeansNoAlert() {
    Dataset<Row> ok = inspections().where("result = 'OK'");
    assertEquals(0, Br5Defects.defectiveBottles(ok).count());
    assertEquals(0, Br5Defects.alerts(Br5Defects.defectRates(ok)).count());
  }
}