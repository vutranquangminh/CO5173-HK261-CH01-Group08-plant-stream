package vn.edu.hcmut.plantstream.spark.jobs;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.sql.Timestamp;
import java.time.ZoneId;
import java.time.ZonedDateTime;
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

class Br4RepairPlanTest {
  private static final ZoneId PLANT = ZoneId.of("Asia/Ho_Chi_Minh");
  private static SparkSession spark;

  @BeforeAll
  static void startSpark() {
    spark = SparkSession.builder()
        .master("local[1]")
        .appName("Br4RepairPlanTest")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.sql.session.timeZone", "Asia/Ho_Chi_Minh")
        .getOrCreate();
  }

  @AfterAll
  static void stopSpark() {
    spark.stop();
  }

  @Test
  void nextShiftChangeIsTheNextOfSixFourteenOrTwentyTwo() {
    ZonedDateTime morning = ZonedDateTime.of(2026, 10, 29, 11, 7, 46, 0, PLANT);
    ZonedDateTime night = ZonedDateTime.of(2026, 10, 29, 23, 0, 0, 0, PLANT);

    assertEquals(ZonedDateTime.of(2026, 10, 29, 14, 0, 0, 0, PLANT), Br4RepairPlan.nextShiftChange(morning));
    assertEquals(ZonedDateTime.of(2026, 10, 30, 6, 0, 0, 0, PLANT), Br4RepairPlan.nextShiftChange(night));
  }

  @Test
  void healthTrendTakesTheLatestHealthAndTheSlopePerHour() {
    StructType schema = new StructType()
        .add("machine_id", DataTypes.StringType)
        .add("ts", DataTypes.TimestampType)
        .add("line", DataTypes.StringType)
        .add("health", DataTypes.DoubleType);
    Dataset<Row> health = spark.createDataFrame(List.of(
        RowFactory.create("L1-CAPPER", Timestamp.valueOf("2026-10-29 08:00:00"), "L1", 90.0),
        RowFactory.create("L1-CAPPER", Timestamp.valueOf("2026-10-29 09:00:00"), "L1", 85.0),
        RowFactory.create("L1-CAPPER", Timestamp.valueOf("2026-10-29 10:00:00"), "L1", 80.0)), schema);

    Row trend = Br4RepairPlan.healthTrend(health).collectAsList().get(0);

    assertEquals(80.0, (double) trend.getAs("health_now"), 1e-9);
    assertEquals(-5.0, (double) trend.getAs("health_slope_24h"), 1e-9);
  }

  @Test
  void ranksByRiskAndProposesTheNextStopAboveTheThreshold() {
    StructType trendSchema = new StructType()
        .add("machine_id", DataTypes.StringType)
        .add("line", DataTypes.StringType)
        .add("health_now", DataTypes.DoubleType)
        .add("health_slope_24h", DataTypes.DoubleType);
    StructType maintSchema = new StructType()
        .add("machine_id", DataTypes.StringType)
        .add("days_since_maint", DataTypes.DoubleType);
    Dataset<Row> trend = spark.createDataFrame(List.of(
        RowFactory.create("L3-MIXER", "L3", 53.0, -171.8),
        RowFactory.create("L3-CAPPER", "L3", 96.0, -9.0),
        RowFactory.create("L2-CAPPER", "L2", 99.0, 2.0)), trendSchema);
    Dataset<Row> maintenance = spark.createDataFrame(List.of(
        RowFactory.create("L3-MIXER", 45.0)), maintSchema);
    ZonedDateTime planTs = ZonedDateTime.of(2026, 10, 29, 11, 7, 46, 0, PLANT);

    List<Row> plan = Br4RepairPlan.rank(trend, maintenance, planTs).orderBy("rank").collectAsList();

    assertEquals(List.of("L3-MIXER", "L3-CAPPER", "L2-CAPPER"),
        plan.stream().map(r -> (String) r.getAs("machine_id")).toList());
    Row top = plan.get(0);
    assertEquals(0.5 * 0.47 + 0.3 + 0.2 * 0.5, (double) top.getAs("risk"), 1e-9);
    assertNotNull(top.getAs("next_stop_ts"));
    assertTrue(((String) top.getAs("reason")).startsWith("repair at next stop: health 53, -171.8 pts/h"));
    assertEquals(0.5 * 0.04 + 0.3 * 0.9 + 0.2 * 0.5, (double) plan.get(1).getAs("risk"), 1e-9);
    assertNull(plan.get(1).getAs("next_stop_ts"));
    assertTrue(((String) plan.get(1).getAs("reason")).endsWith("no maintenance record"));
  }
}
