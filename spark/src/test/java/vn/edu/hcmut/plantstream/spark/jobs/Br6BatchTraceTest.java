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

class Br6BatchTraceTest {
  private static SparkSession spark;

  @BeforeAll
  static void start() {
    spark = SparkSession.builder().master("local[1]").appName("Br6BatchTraceTest")
        .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "1")
        .config("spark.sql.session.timeZone", "UTC").getOrCreate();
  }

  @AfterAll
  static void stop() {
    spark.stop();
  }

  private static Timestamp at(int second) {
    return Timestamp.from(Timestamp.valueOf("2026-11-02 10:00:00").toInstant().plusSeconds(second));
  }

  @Test
  void tracesOnlyFinishedBatchAndExcludesClosingSecond() {
    Dataset<Row> mes = spark.createDataFrame(List.of(
        RowFactory.create(at(0), 1L, "batch", "L1", "WATER_500ML", at(0), null,
            List.of(RowFactory.create("CAP", "lot-1"))),
        RowFactory.create(at(60), 2L, "batch", "L1", "WATER_500ML", at(0), at(60),
            List.of(RowFactory.create("CAP", "lot-1")))), Schemas.MES_SCHEMA);
    Dataset<Row> qc = spark.createDataFrame(List.of(
        RowFactory.create(at(1), "L1", 1L, "b1", "batch", "OK", 0.99),
        RowFactory.create(at(2), "L1", 2L, "b2", "batch", "CAP", 0.25),
        RowFactory.create(at(60), "L1", 3L, "b3", "batch", "CAP", 0.25)), Schemas.QC_SCHEMA);
    Dataset<Row> sensor = spark.createDataFrame(List.of(
        RowFactory.create(at(1), "L1", "L1-FILLER", 1L, "RUN", 10L, 1.0, 55.0, 3.2, 12.0),
        RowFactory.create(at(2), "L1", "L1-CAPPER", 1L, "RUN", 20L, 2.0, 55.0, 3.2, 12.0),
        RowFactory.create(at(60), "L1", "L1-CAPPER", 2L, "RUN", 30L, 100.0, 55.0, 3.2, 12.0)),
        Schemas.SENSOR_SCHEMA);
    List<Row> rows = Br6BatchTrace.traceRows(mes, qc, sensor).collectAsList();
    assertEquals(1, rows.size());
    Row row = rows.get(0);
    assertEquals("batch", row.getAs("batch_id"));
    assertEquals(2L, ((Number) row.getAs("bottles_total")).longValue());
    assertEquals(1L, ((Number) row.getAs("defects")).longValue());
    assertEquals(0.5, (Double) row.getAs("defect_rate"));
    assertEquals(1.5, (Double) row.getAs("vibration_avg"));
    assertEquals("L1-CAPPER", row.getAs("worst_machine"));
    scala.collection.Map<String, String> lots = row.getAs("lots");
    assertEquals("lot-1", lots.apply("CAP"));
  }

  @Test
  void batchWithoutInspectionsOrSensorsStillHasTrace() {
    Dataset<Row> mes = spark.createDataFrame(List.of(
        RowFactory.create(at(60), 2L, "empty", "L1", "WATER_500ML", at(0), at(60),
            List.of(RowFactory.create("CAP", "lot-1")))), Schemas.MES_SCHEMA);
    Dataset<Row> qc = spark.createDataFrame(List.<Row>of(), Schemas.QC_SCHEMA);
    Dataset<Row> sensor = spark.createDataFrame(List.<Row>of(), Schemas.SENSOR_SCHEMA);
    Row row = Br6BatchTrace.traceRows(mes, qc, sensor).first();
    assertEquals(0L, ((Number) row.getAs("bottles_total")).longValue());
    assertEquals(0L, ((Number) row.getAs("defects")).longValue());
    assertNull(row.getAs("worst_machine"));
  }
}