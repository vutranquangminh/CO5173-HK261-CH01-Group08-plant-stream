package vn.edu.hcmut.plantstream.spark.jobs;

import static org.apache.spark.sql.functions.avg;
import static org.apache.spark.sql.functions.broadcast;
import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.concat;
import static org.apache.spark.sql.functions.cos;
import static org.apache.spark.sql.functions.count;
import static org.apache.spark.sql.functions.countDistinct;
import static org.apache.spark.sql.functions.date_format;
import static org.apache.spark.sql.functions.expr;
import static org.apache.spark.sql.functions.floor;
import static org.apache.spark.sql.functions.greatest;
import static org.apache.spark.sql.functions.lit;
import static org.apache.spark.sql.functions.log;
import static org.apache.spark.sql.functions.max;
import static org.apache.spark.sql.functions.min;
import static org.apache.spark.sql.functions.pmod;
import static org.apache.spark.sql.functions.round;
import static org.apache.spark.sql.functions.sqrt;
import static org.apache.spark.sql.functions.stddev_samp;
import static org.apache.spark.sql.functions.to_timestamp;
import static org.apache.spark.sql.functions.unix_timestamp;
import static org.apache.spark.sql.functions.xxhash64;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.expressions.Window;
import org.apache.spark.sql.expressions.WindowSpec;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import scala.collection.JavaConverters;
import vn.edu.hcmut.plantstream.spark.Config;
import vn.edu.hcmut.plantstream.spark.Job;

/**
 * Seed (#2): Microsoft Azure Predictive Maintenance CSVs -> per-second signal profile of the 12 plant machines.
 *
 * <p>Batch job, run once after the Kaggle files are in {@code data/seed/azure-pdm/} ({@code make seed}):
 *
 * <ol>
 *   <li>The 12 PdM machines with the most failures become {@code L1-MIXER} .. {@code L3-LABELER}.
 *   <li>Each gets a normal day: the first full day with no failure within {@link #MARGIN_DAYS} days.
 *   <li>Its hourly telemetry is z-scored per PdM machine and mapped to the plant signals (vibration -> vibration,
 *       pressure -> pressure, volt -> current, rotate -> temp; PdM has no temperature), then interpolated to seconds:
 *       {@code value = mean + SHAPE x sd x z(t) + sd x noise}, with the plant mean and per-second sd of the simulator.
 *       {@code SEED_SHAPE} (0.5) keeps the PdM hour-to-hour shape smaller than the second-to-second noise, so healthy
 *       minutes stay near the baseline and a degradation stands out.
 * </ol>
 *
 * <p>Outputs in {@code SEED_DIR} ({@code data/seed}): {@code seed.parquet} (BR3 baseline, {@code SEED_PATH}),
 * {@code profile/} (gzipped CSV the simulator replays, the same values), {@code maintenance.csv} (BR4,
 * {@code MAINT_PATH}; PdM dates moved so the last PdM day is {@code SEED_ANCHOR}, default today) and
 * {@code summary.json} (data characteristics for report section 2). The noise comes from a hash of machine and
 * second, so every run writes the same values.
 */
public final class SeedPrepare implements Job {
  public static final String NAME = "seed_prepare";
  static final int MACHINES = 12;
  static final List<String> TYPES = List.of("MIXER", "FILLER", "CAPPER", "LABELER");
  static final int DAY_SECONDS = 86_400;
  /** Days without a failure on each side of the normal day. */
  static final int MARGIN_DAYS = 7;
  static final double SHAPE = Double.parseDouble(Config.env("SEED_SHAPE", "0.5"));

  /** Plant signal, PdM source column, RUN mean and per-second sd of the simulator, decimals, unit. */
  record Signal(String name, String source, double mean, double sd, int decimals, String unit) {}

  static final List<Signal> SIGNALS = List.of(
      new Signal("vibration", "vibration", 0.45, 0.03, 4, "mm/s"),
      new Signal("temp", "rotate", 55, 1.5, 2, "degC"),
      new Signal("pressure", "pressure", 3.2, 0.1, 3, "bar"),
      new Signal("current", "volt", 12, 0.6, 2, "A"));

  /** A PdM machine and the plant machine it becomes. */
  record Selected(int pdmMachine, String machineId, String line, String model, int age, long failures) {}

  static final StructType TELEMETRY = new StructType()
      .add("datetime", DataTypes.TimestampType)
      .add("machineID", DataTypes.IntegerType)
      .add("volt", DataTypes.DoubleType)
      .add("rotate", DataTypes.DoubleType)
      .add("pressure", DataTypes.DoubleType)
      .add("vibration", DataTypes.DoubleType);
  static final StructType FAILURES = new StructType()
      .add("datetime", DataTypes.TimestampType)
      .add("machineID", DataTypes.IntegerType)
      .add("failure", DataTypes.StringType);
  static final StructType MAINT = new StructType()
      .add("datetime", DataTypes.TimestampType)
      .add("machineID", DataTypes.IntegerType)
      .add("comp", DataTypes.StringType);
  static final StructType ERRORS = new StructType()
      .add("datetime", DataTypes.TimestampType)
      .add("machineID", DataTypes.IntegerType)
      .add("errorID", DataTypes.StringType);
  static final StructType MACHINE_LIST = new StructType()
      .add("machineID", DataTypes.IntegerType)
      .add("model", DataTypes.StringType)
      .add("age", DataTypes.IntegerType);
  /** Normal day of each selected machine, built on the driver. */
  static final StructType DAYS = new StructType()
      .add("pdm_machine", DataTypes.IntegerType)
      .add("machine_id", DataTypes.StringType)
      .add("line", DataTypes.StringType)
      .add("pdm_day", DataTypes.StringType);

  /** The machines with the most failures (ties: lower PdM id), named in line order MIXER, FILLER, CAPPER, LABELER. */
  static List<Selected> select(Dataset<Row> failures, Dataset<Row> machines, int count) {
    List<Row> rows = machines.join(failures.groupBy("machineID").count(), "machineID")
        .orderBy(col("count").desc(), col("machineID").asc())
        .limit(count)
        .collectAsList();
    if (rows.size() < count) {
      throw new IllegalStateException(NAME + ": only " + rows.size() + " machines have a failure, need " + count);
    }
    List<Selected> selected = new ArrayList<>();
    for (int i = 0; i < rows.size(); i++) {
      Row row = rows.get(i);
      String line = "L" + (i / TYPES.size() + 1);
      selected.add(new Selected(row.<Integer>getAs("machineID"), line + "-" + TYPES.get(i % TYPES.size()), line,
          row.<String>getAs("model"), row.<Integer>getAs("age"), row.<Long>getAs("count")));
    }
    return selected;
  }

  /** First day in {@code first..last} more than {@code margin} days away from every failure. */
  static LocalDate normalDay(List<LocalDate> failureDays, LocalDate first, LocalDate last, int margin) {
    for (LocalDate day = first; !day.isAfter(last); day = day.plusDays(1)) {
      LocalDate candidate = day;
      if (failureDays.stream().allMatch(f -> Math.abs(ChronoUnit.DAYS.between(candidate, f)) > margin)) {
        return day;
      }
    }
    throw new IllegalStateException(NAME + ": no day without a failure within " + margin + " days");
  }

  /** Adds {@code z_<pdm column>}: the reading as a z-score over the whole year of its PdM machine. */
  static Dataset<Row> zScores(Dataset<Row> telemetry) {
    WindowSpec machine = Window.partitionBy("machineID");
    Dataset<Row> z = telemetry;
    for (Signal signal : SIGNALS) {
      Column value = col(signal.source());
      z = z.withColumn("z_" + signal.source(),
          value.minus(avg(value).over(machine)).divide(stddev_samp(value).over(machine)));
    }
    return z;
  }

  /** Hours 0..24 of each machine's normal day: {@code machine_id, line, pdm_machine, pdm_day, hour, z_*}. */
  static Dataset<Row> hourly(Dataset<Row> z, Dataset<Row> days) {
    Column hour = unix_timestamp(col("datetime")).minus(unix_timestamp(to_timestamp(col("pdm_day")))).divide(3600);
    List<Column> columns = new ArrayList<>(List.of(col("machine_id"), col("line"), col("pdm_machine"),
        col("pdm_day"), hour.cast("int").alias("hour")));
    for (Signal signal : SIGNALS) {
      columns.add(col("z_" + signal.source()));
    }
    return z.join(days, z.col("machineID").equalTo(days.col("pdm_machine")))
        .where(hour.between(0, 24))
        .select(columns.toArray(new Column[0]));
  }

  /**
   * One row per machine and second of the day: the hourly z linearly interpolated, scaled by {@code shape} plant
   * standard deviations, plus {@code noise} standard deviations of hashed Gaussian noise.
   */
  static Dataset<Row> perSecond(SparkSession spark, Dataset<Row> hourly, double shape, double noise) {
    Dataset<Row> grid = hourly.select("machine_id", "line", "pdm_machine", "pdm_day").distinct()
        .crossJoin(spark.range(0, DAY_SECONDS).toDF("second"))
        .withColumn("hour", floor(col("second").divide(3600)).cast("int"))
        .withColumn("frac", col("second").mod(3600).divide(3600.0));
    List<Column> from = new ArrayList<>(List.of(col("machine_id"), col("hour")));
    List<Column> to = new ArrayList<>(List.of(col("machine_id"), col("hour").minus(1).alias("hour")));
    for (Signal signal : SIGNALS) {
      from.add(col("z_" + signal.source()).alias("a_" + signal.name()));
      to.add(col("z_" + signal.source()).alias("b_" + signal.name()));
    }
    // hour h gives the value at the start of the hour (a_*), hour h + 1 the value at its end (b_*)
    Dataset<Row> joined = grid
        .join(broadcast(hourly.select(from.toArray(new Column[0]))), using("machine_id", "hour"))
        .join(broadcast(hourly.select(to.toArray(new Column[0]))), using("machine_id", "hour"));
    List<Column> out = new ArrayList<>(List.of(col("machine_id"), col("line"),
        col("second").cast("int").alias("second"), lit("RUN").alias("state")));
    for (Signal signal : SIGNALS) {
      Column a = col("a_" + signal.name());
      Column z = a.plus(col("frac").multiply(col("b_" + signal.name()).minus(a)));
      Column value = lit(signal.mean())
          .plus(z.multiply(shape * signal.sd()))
          .plus(gauss(signal.name()).multiply(noise * signal.sd()));
      out.add(round(greatest(value, lit(0.0)), signal.decimals()).alias(signal.name()));
    }
    out.add(col("pdm_machine"));
    out.add(col("pdm_day"));
    return joined.select(out.toArray(new Column[0]));
  }

  /** Standard normal noise from a hash of machine, second and signal (Box-Muller), the same on every run. */
  static Column gauss(String salt) {
    double scale = (double) (1L << 31);
    Column u1 = pmod(xxhash64(col("machine_id"), col("second"), lit(salt + "/1")), lit(1L << 31))
        .plus(0.5).divide(scale);
    Column u2 = pmod(xxhash64(col("machine_id"), col("second"), lit(salt + "/2")), lit(1L << 31)).divide(scale);
    return sqrt(log(u1).multiply(-2.0)).multiply(cos(u2.multiply(2 * Math.PI)));
  }

  /** PdM maintenance of the selected machines, renamed and moved {@code shiftDays} days later. */
  static Dataset<Row> maintenance(Dataset<Row> maint, Dataset<Row> days, long shiftDays) {
    return maint.join(days, maint.col("machineID").equalTo(days.col("pdm_machine")))
        .select(
            col("machine_id"),
            date_format(expr("datetime + INTERVAL " + shiftDays + " DAYS"), "yyyy-MM-dd HH:mm:ss").alias("maint_ts"),
            col("comp").alias("component"),
            concat(lit("PdM machine "), col("machineID").cast("string"), lit(" on "),
                date_format(col("datetime"), "yyyy-MM-dd")).alias("note"))
        .orderBy("machine_id", "maint_ts");
  }

  /** Mean z-score of every PdM signal in the 24 hours before each kind of failure (all 100 machines). */
  static Dataset<Row> preFailure(Dataset<Row> z, Dataset<Row> failures) {
    Dataset<Row> before = failures.select(col("machineID").alias("f_machine"), col("datetime").alias("f_ts"),
        col("failure"));
    List<Column> means = new ArrayList<>();
    for (Signal signal : SIGNALS) {
      means.add(avg(col("z_" + signal.source())).alias(signal.source()));
    }
    return z.join(before, expr("machineID = f_machine AND datetime > f_ts - INTERVAL 24 HOURS AND datetime <= f_ts"))
        .groupBy("failure")
        .agg(countDistinct(col("f_machine"), col("f_ts")).alias("failures"), means.toArray(new Column[0]))
        .orderBy("failure");
  }

  private static scala.collection.Seq<String> using(String... columns) {
    return JavaConverters.asScalaBufferConverter(Arrays.asList(columns)).asScala().toSeq();
  }

  private static Dataset<Row> csv(SparkSession spark, Path file, StructType schema) {
    return spark.read()
        .option("header", "true")
        .option("timestampFormat", "yyyy-MM-dd HH:mm:ss")
        .schema(schema)
        .csv(file.toString());
  }

  @Override
  public void run(SparkSession spark) throws Exception {
    Path dir = Path.of(Config.env("SEED_DIR", "data/seed"));
    Path in = dir.resolve("azure-pdm");
    for (String name : List.of("PdM_telemetry.csv", "PdM_failures.csv", "PdM_maint.csv", "PdM_machines.csv",
        "PdM_errors.csv")) {
      if (!Files.exists(in.resolve(name))) {
        throw new IllegalStateException(NAME + ": missing " + in.resolve(name) + "; download the Kaggle dataset "
            + "arnabbiswas1/microsoft-azure-predictive-maintenance and unzip it into " + in);
      }
    }
    Dataset<Row> telemetry = csv(spark, in.resolve("PdM_telemetry.csv"), TELEMETRY).cache();
    Dataset<Row> failures = csv(spark, in.resolve("PdM_failures.csv"), FAILURES).cache();
    Dataset<Row> maint = csv(spark, in.resolve("PdM_maint.csv"), MAINT);
    Dataset<Row> errors = csv(spark, in.resolve("PdM_errors.csv"), ERRORS);
    Dataset<Row> machines = csv(spark, in.resolve("PdM_machines.csv"), MACHINE_LIST).cache();

    // Dates as strings in the session (plant) time zone, so the driver's JVM time zone never shifts them.
    Row range = telemetry.agg(date_format(min("datetime"), "yyyy-MM-dd"), date_format(max("datetime"), "yyyy-MM-dd"))
        .first();
    LocalDate firstDay = LocalDate.parse(range.getString(0)).plusDays(1);
    LocalDate lastDay = LocalDate.parse(range.getString(1)).minusDays(1);

    List<Selected> selected = select(failures, machines, MACHINES);
    List<Row> dayRows = new ArrayList<>();
    List<Map<String, Object>> mapping = new ArrayList<>();
    for (Selected machine : selected) {
      List<LocalDate> failureDays = new ArrayList<>();
      for (Row row : failures.where(col("machineID").equalTo(machine.pdmMachine()))
          .select(date_format(col("datetime"), "yyyy-MM-dd")).collectAsList()) {
        failureDays.add(LocalDate.parse(row.getString(0)));
      }
      LocalDate day = normalDay(failureDays, firstDay, lastDay, MARGIN_DAYS);
      dayRows.add(RowFactory.create(machine.pdmMachine(), machine.machineId(), machine.line(), day.toString()));
      Map<String, Object> entry = new LinkedHashMap<>();
      entry.put("machine_id", machine.machineId());
      entry.put("pdm_machine", machine.pdmMachine());
      entry.put("model", machine.model());
      entry.put("age", machine.age());
      entry.put("failures", machine.failures());
      entry.put("normal_day", day.toString());
      mapping.add(entry);
    }
    Dataset<Row> days = spark.createDataFrame(dayRows, DAYS);

    Dataset<Row> z = zScores(telemetry).cache();
    Dataset<Row> hourly = hourly(z, days).cache();
    for (Row row : hourly.groupBy("machine_id").count().collectAsList()) {
      if (row.<Long>getAs("count") != 25) {
        throw new IllegalStateException(NAME + ": " + row.getAs("machine_id") + " has " + row.getAs("count")
            + " hourly readings on its normal day, expected 25");
      }
    }
    Dataset<Row> seed = perSecond(spark, hourly, SHAPE, 1.0).cache();
    seed.write().mode("overwrite").parquet(dir.resolve("seed.parquet").toString());
    seed.select("machine_id", "second", "vibration", "temp", "pressure", "current")
        .orderBy("machine_id", "second")
        .coalesce(1)
        .write().mode("overwrite").option("header", "true").option("compression", "gzip")
        .csv(dir.resolve("profile").toString());

    ZoneId zone = ZoneId.of(Config.PLANT_TZ);
    String anchorEnv = Config.env("SEED_ANCHOR", "");
    LocalDate anchor = anchorEnv.isEmpty() ? LocalDate.now(zone) : LocalDate.parse(anchorEnv);
    long shiftDays = ChronoUnit.DAYS.between(LocalDate.parse(range.getString(1)), anchor);
    List<Row> history = maintenance(maint, days, shiftDays).collectAsList();
    writeMaintenance(dir.resolve("maintenance.csv"), history);

    Map<String, Object> summary = summary(telemetry, failures, maint, errors, machines, z);
    Map<String, Object> plant = new LinkedHashMap<>();
    List<Map<String, Object>> signals = new ArrayList<>();
    for (Signal signal : SIGNALS) {
      Map<String, Object> entry = new LinkedHashMap<>();
      entry.put("plant", signal.name());
      entry.put("pdm", signal.source());
      entry.put("unit", signal.unit());
      entry.put("run_mean", signal.mean());
      entry.put("noise_sd", signal.sd());
      signals.add(entry);
    }
    plant.put("signals", signals);
    plant.put("shape", SHAPE);
    plant.put("margin_days", MARGIN_DAYS);
    plant.put("machines", mapping);
    summary.put("mapping", plant);
    Map<String, Object> outputs = new LinkedHashMap<>();
    outputs.put("seed_rows", seed.count());
    outputs.put("seconds_per_machine", DAY_SECONDS);
    outputs.put("maintenance_rows", history.size());
    outputs.put("anchor", anchor.toString());
    outputs.put("shift_days", shiftDays);
    summary.put("outputs", outputs);
    summary.put("generated_ts", OffsetDateTime.now(zone).toString());
    new ObjectMapper().enable(SerializationFeature.INDENT_OUTPUT)
        .writeValue(dir.resolve("summary.json").toFile(), summary);
    System.out.printf("%s: %d machines, %d seed rows, %d maintenance rows -> %s%n",
        NAME, selected.size(), outputs.get("seed_rows"), history.size(), dir);
  }

  private static void writeMaintenance(Path file, List<Row> rows) throws IOException {
    try (BufferedWriter out = Files.newBufferedWriter(file, StandardCharsets.UTF_8)) {
      out.write("machine_id,maint_ts,component,note\n");
      for (Row row : rows) {
        out.write(row.getString(0) + "," + row.getString(1) + "," + row.getString(2) + "," + row.getString(3) + "\n");
      }
    }
  }

  /** Characteristics of the source data for report section 2. */
  private static Map<String, Object> summary(Dataset<Row> telemetry, Dataset<Row> failures, Dataset<Row> maint,
      Dataset<Row> errors, Dataset<Row> machines, Dataset<Row> z) {
    Map<String, Object> summary = new LinkedHashMap<>();
    summary.put("source", "Microsoft Azure Predictive Maintenance, "
        + "https://www.kaggle.com/datasets/arnabbiswas1/microsoft-azure-predictive-maintenance");

    Map<String, Object> telemetryInfo = new LinkedHashMap<>();
    Row range = telemetry.agg(count(lit(1)), date_format(min("datetime"), "yyyy-MM-dd HH:mm"),
        date_format(max("datetime"), "yyyy-MM-dd HH:mm"), countDistinct("machineID")).first();
    telemetryInfo.put("rows", range.getLong(0));
    telemetryInfo.put("from", range.getString(1));
    telemetryInfo.put("to", range.getString(2));
    telemetryInfo.put("machines", range.getLong(3));
    telemetryInfo.put("granularity", "1 hour");
    Map<String, Object> stats = new LinkedHashMap<>();
    for (Signal signal : SIGNALS) {
      Row row = telemetry.agg(avg(signal.source()), stddev_samp(signal.source()), min(signal.source()),
          max(signal.source())).first();
      Map<String, Object> entry = new LinkedHashMap<>();
      entry.put("mean", row.getDouble(0));
      entry.put("std", row.getDouble(1));
      entry.put("min", row.getDouble(2));
      entry.put("max", row.getDouble(3));
      stats.put(signal.source(), entry);
    }
    telemetryInfo.put("signals", stats);
    summary.put("telemetry", telemetryInfo);

    Map<String, Object> machineInfo = new LinkedHashMap<>();
    machineInfo.put("count", machines.count());
    machineInfo.put("by_model", counts(machines, "model"));
    Row ages = machines.agg(min("age"), max("age"), avg("age")).first();
    machineInfo.put("age_min", ages.getInt(0));
    machineInfo.put("age_max", ages.getInt(1));
    machineInfo.put("age_mean", ages.getDouble(2));
    summary.put("machines", machineInfo);

    summary.put("failures", totals(failures, "failure"));
    summary.put("maintenance", totals(maint, "comp"));
    summary.put("errors", totals(errors, "errorID"));

    Map<String, Object> signature = new LinkedHashMap<>();
    for (Row row : preFailure(z, failures).collectAsList()) {
      Map<String, Object> entry = new LinkedHashMap<>();
      entry.put("failures", row.<Long>getAs("failures"));
      for (Signal signal : SIGNALS) {
        entry.put("z_" + signal.source(), row.<Double>getAs(signal.source()));
      }
      signature.put(row.getAs("failure"), entry);
    }
    summary.put("pre_failure_mean_z_24h", signature);
    return summary;
  }

  private static Map<String, Object> totals(Dataset<Row> df, String column) {
    Map<String, Object> totals = new LinkedHashMap<>();
    totals.put("total", df.count());
    totals.put("by_" + column, counts(df, column));
    return totals;
  }

  private static Map<String, Long> counts(Dataset<Row> df, String column) {
    Map<String, Long> counts = new LinkedHashMap<>();
    for (Row row : df.groupBy(column).count().orderBy(column).collectAsList()) {
      counts.put(String.valueOf(row.get(0)), row.getLong(1));
    }
    return counts;
  }
}
