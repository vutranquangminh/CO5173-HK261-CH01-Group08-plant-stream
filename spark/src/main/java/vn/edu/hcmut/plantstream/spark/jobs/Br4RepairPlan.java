package vn.edu.hcmut.plantstream.spark.jobs;

import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.covar_pop;
import static org.apache.spark.sql.functions.first;
import static org.apache.spark.sql.functions.format_string;
import static org.apache.spark.sql.functions.greatest;
import static org.apache.spark.sql.functions.least;
import static org.apache.spark.sql.functions.lit;
import static org.apache.spark.sql.functions.max;
import static org.apache.spark.sql.functions.max_by;
import static org.apache.spark.sql.functions.row_number;
import static org.apache.spark.sql.functions.unix_timestamp;
import static org.apache.spark.sql.functions.var_pop;
import static org.apache.spark.sql.functions.when;

import java.sql.Date;
import java.sql.Timestamp;
import java.time.LocalDate;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.expressions.Window;
import org.apache.spark.sql.expressions.WindowSpec;
import vn.edu.hcmut.plantstream.spark.Config;
import vn.edu.hcmut.plantstream.spark.Job;
import vn.edu.hcmut.plantstream.spark.Streams;

/**
 * BR4 repair plan: ranks machines by repair risk and suggests the next planned stop.
 *
 * <p>Batch job, run hourly. Inputs: the last 24 hours of {@code machine_health} and {@code maintenance_log}. Per
 * machine:
 *
 * <pre>
 * risk = 0.5 x (100 - health_now) / 100
 *      + 0.3 x min(1, max(0, -slope) / SLOPE_FULL)        slope = least-squares health points per hour over 24 h
 *      + 0.2 x min(1, days_since_maint / MAINT_FULL_DAYS)  0.5 when the machine has no maintenance record
 * </pre>
 *
 * <p>Machines with {@code risk >= RISK_STOP} get the next planned stop: the next shift change at 06:00, 14:00 or
 * 22:00 plant time.
 */
public final class Br4RepairPlan implements Job {
  public static final String NAME = "br4_repair_plan";
  static final String TABLE = "repair_plan";
  static final double SLOPE_FULL = Double.parseDouble(Config.env("SLOPE_FULL", "10"));
  static final double MAINT_FULL_DAYS = Double.parseDouble(Config.env("MAINT_FULL_DAYS", "90"));
  static final double RISK_STOP = Double.parseDouble(Config.env("RISK_STOP", "0.4"));
  private static final int[] SHIFT_CHANGES = {6, 14, 22};

  static ZonedDateTime nextShiftChange(ZonedDateTime now) {
    for (int dayOffset = 0; dayOffset <= 1; dayOffset++) {
      LocalDate day = now.toLocalDate().plusDays(dayOffset);
      for (int hour : SHIFT_CHANGES) {
        ZonedDateTime candidate = day.atTime(hour, 0).atZone(now.getZone());
        if (candidate.isAfter(now)) {
          return candidate;
        }
      }
    }
    throw new IllegalStateException("unreachable: a shift change always exists within two days");
  }

  private static Dataset<Row> readTable(SparkSession spark, String table) {
    return spark.read()
        .format("org.apache.spark.sql.cassandra")
        .option("keyspace", Config.KEYSPACE)
        .option("table", table)
        .load();
  }

  /** Latest health and the 24-hour least-squares slope (points per hour) per machine. */
  public static Dataset<Row> healthTrend(Dataset<Row> health) {
    return health.withColumn("t", unix_timestamp(col("ts")).divide(3600.0))
        .groupBy("machine_id")
        .agg(
            first("line").alias("line"),
            max_by(col("health"), col("ts")).alias("health_now"),
            covar_pop("t", "health").alias("cov"),
            var_pop("t").alias("var"))
        .withColumn("health_slope_24h", when(col("var").gt(0), col("cov").divide(col("var"))).otherwise(lit(0.0)))
        .drop("cov", "var");
  }

  /** Days since the last maintenance per machine. */
  public static Dataset<Row> lastMaintenance(Dataset<Row> maintenance, ZonedDateTime planTs) {
    return maintenance.groupBy("machine_id")
        .agg(max("maint_ts").alias("last_maint_ts"))
        .withColumn("days_since_maint",
            lit(planTs.toEpochSecond()).minus(col("last_maint_ts").cast("long")).divide(86400.0))
        .drop("last_maint_ts");
  }

  public static Dataset<Row> rank(Dataset<Row> trend, Dataset<Row> maintenance, ZonedDateTime planTs) {
    Column maintTerm = when(col("days_since_maint").isNull(), lit(0.5))
        .otherwise(least(lit(1.0), col("days_since_maint").divide(MAINT_FULL_DAYS)));
    Column risk = lit(0.5).multiply(lit(100.0).minus(col("health_now"))).divide(100.0)
        .plus(lit(0.3).multiply(least(lit(1.0), greatest(lit(0.0), col("health_slope_24h").multiply(-1))
            .divide(SLOPE_FULL))))
        .plus(lit(0.2).multiply(maintTerm));
    Column maintText = when(col("days_since_maint").isNull(), lit("no maintenance record"))
        .otherwise(format_string("%.0f days since maintenance", col("days_since_maint")));
    Column action = when(col("risk").geq(RISK_STOP), lit("repair at next stop")).otherwise(lit("monitor"));
    WindowSpec order = Window.orderBy(col("risk").desc(), col("machine_id"));
    Timestamp nextStop = Timestamp.from(nextShiftChange(planTs).toInstant());

    return trend.join(maintenance, trend.col("machine_id").equalTo(maintenance.col("machine_id")), "left")
        .drop(maintenance.col("machine_id"))
        .withColumn("risk", risk)
        .withColumn("rank", row_number().over(order))
        .withColumn("next_stop_ts", when(col("risk").geq(RISK_STOP), lit(nextStop)))
        .withColumn("reason", format_string("%s: health %.0f, %+.1f pts/h over 24 h, %s",
            action, col("health_now"), col("health_slope_24h"), maintText))
        .select(
            lit(Date.valueOf(planTs.toLocalDate())).alias("day"),
            lit(Timestamp.from(planTs.toInstant())).alias("plan_ts"),
            col("rank"),
            col("machine_id"),
            col("line"),
            col("risk"),
            col("health_now"),
            col("health_slope_24h"),
            col("days_since_maint"),
            col("next_stop_ts"),
            col("reason"));
  }

  @Override
  public void run(SparkSession spark) {
    ZonedDateTime planTs = ZonedDateTime.now(ZoneId.of(Config.PLANT_TZ)).withNano(0);
    ZonedDateTime since = planTs.minusHours(24);
    Dataset<Row> health = readTable(spark, "machine_health")
        .where(col("day").isin(Date.valueOf(planTs.toLocalDate()), Date.valueOf(since.toLocalDate()))
            .and(col("ts").geq(lit(Timestamp.from(since.toInstant())))));
    Dataset<Row> plan = rank(healthTrend(health), lastMaintenance(readTable(spark, "maintenance_log"), planTs),
        planTs).cache();

    long machines = plan.count();
    if (machines == 0) {
      throw new IllegalStateException(NAME + ": no machine_health rows in the last 24 hours; run br3_machine_health");
    }
    Streams.writeCassandra(plan, TABLE);
    System.out.printf("%s: ranked %d machines at %s%n", NAME, machines, planTs);
    plan.select("rank", "machine_id", "risk", "reason").show(false);
  }
}
