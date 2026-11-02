package vn.edu.hcmut.plantstream.spark.jobs;

import static org.apache.spark.sql.functions.abs;
import static org.apache.spark.sql.functions.coalesce;
import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.count;
import static org.apache.spark.sql.functions.countDistinct;
import static org.apache.spark.sql.functions.date_trunc;
import static org.apache.spark.sql.functions.lag;
import static org.apache.spark.sql.functions.last;
import static org.apache.spark.sql.functions.lit;
import static org.apache.spark.sql.functions.max;
import static org.apache.spark.sql.functions.min;
import static org.apache.spark.sql.functions.sum;
import static org.apache.spark.sql.functions.unix_timestamp;
import static org.apache.spark.sql.functions.when;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.sql.Timestamp;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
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
import vn.edu.hcmut.plantstream.spark.Schemas;

/**
 * Correctness check (#7): what the simulator published against what reached Parquet and Cassandra, and BR1 and BR2
 * recomputed offline.
 *
 * <ol>
 *   <li>Input completeness: every (topic, key) of the run's manifests must arrive in the raw Parquet with each
 *       {@code seq_no} from {@code first_seq} to {@code last_seq} exactly once (missing and duplicates = 0).
 *   <li>BR1: an oracle recomputes {@code oee_by_line} from the raw Parquet with window functions over the whole
 *       history ({@code lag} of the counters, {@code date_trunc} minutes) instead of the job's streaming state,
 *       then every minute of the run is compared: same rows, same counts, KPIs within 1e-6.
 *   <li>BR2: an oracle recomputes the alerts (state transitions with {@code lag}, line stalls with a running
 *       maximum of the last counter change) and compares {@code (target, ts, kind, value)}.
 * </ol>
 *
 * <p>Inputs: the simulator manifests in {@code EVAL_DIR} ({@code data/eval/current/manifest-*.json}), the raw
 * Parquet of {@code raw_to_parquet}, {@code oee_by_line} and {@code alerts} of {@code KEYSPACE}. Output:
 * {@code eval/results/correctness-<A|B>-<run>.csv} with the columns of the evaluation plan. The restart (stream
 * killed, then resumed from its checkpoint) is driven by {@code eval/correctness.sh}.
 */
public final class CorrectnessCheck implements Job {
  public static final String NAME = "correctness_check";
  static final String EVAL_DIR = Config.env("EVAL_DIR", "data/eval/current");
  static final String RESULTS_DIR = Config.env("EVAL_RESULTS", "eval/results");
  static final double RATED_SPEED = Double.parseDouble(Config.env("RATED_SPEED", "10"));
  static final long STALL_SECONDS = Long.parseLong(Config.env("STALL_SECONDS", "10"));
  static final double TOLERANCE = 1e-6;
  /** Kafka key field of each topic; {@code seq_no} is continuous per key. */
  static final Map<String, String> KEYS = Map.of(
      Schemas.SENSOR, "machine_id",
      Schemas.QC, "line",
      Schemas.MES, "batch_id",
      Schemas.ERP, "material",
      Schemas.PLAN, "line");
  static final String CSV_HEADER = "criterion,solution,run_id,workload_machines,scenario,input_sha256,code_sha,"
      + "plan_sha,metric,unit,observed,target,pass_fail_blocked,method_command,evidence_path";

  /** One measured value and its target. */
  record Metric(String metric, String unit, double observed, String target, boolean pass) {}

  /** Expected sequence ranges, one row per manifest and key. */
  static final StructType RANGES = new StructType()
      .add("topic", DataTypes.StringType)
      .add("r_key", DataTypes.StringType)
      .add("first_seq", DataTypes.LongType)
      .add("last_seq", DataTypes.LongType);

  /**
   * Per key: {@code expected} sequence numbers, distinct ones {@code received} inside the ranges, {@code missing}
   * and {@code duplicates}. {@code observed} has {@code key, seq_no}; records outside every range (other runs) are
   * ignored.
   */
  static Dataset<Row> completeness(Dataset<Row> observed, Dataset<Row> ranges) {
    Dataset<Row> inRange = observed.join(ranges, observed.col("key").equalTo(ranges.col("r_key"))
        .and(observed.col("seq_no").between(ranges.col("first_seq"), ranges.col("last_seq"))));
    Dataset<Row> got = inRange.groupBy("r_key")
        .agg(count(lit(1)).alias("rows"), countDistinct("seq_no").alias("distinct"));
    return ranges.groupBy("r_key")
        .agg(sum(col("last_seq").minus(col("first_seq")).plus(1)).alias("expected"))
        .join(got, using("r_key"), "left")
        .select(
            col("r_key").alias("key"),
            col("expected"),
            coalesce(col("distinct"), lit(0L)).alias("received"),
            col("expected").minus(coalesce(col("distinct"), lit(0L))).alias("missing"),
            coalesce(col("rows"), lit(0L)).minus(coalesce(col("distinct"), lit(0L))).alias("duplicates"));
  }

  /** {@code oee_by_line} recomputed from raw sensor readings and inspections. */
  static Dataset<Row> oeeOracle(Dataset<Row> sensor, Dataset<Row> qc, double ratedSpeed) {
    WindowSpec byMachine = Window.partitionBy("machine_id").orderBy("ts");
    Dataset<Row> seconds = sensor
        .withColumn("delta", col("bottle_count").minus(lag("bottle_count", 1).over(byMachine)))
        .groupBy("line", "ts")
        .agg(
            max(when(col("state").equalTo("STOP"), 1).otherwise(0)).alias("any_stop"),
            sum(when(col("machine_id").endsWith("-LABELER"), coalesce(col("delta"), lit(0L))).otherwise(0L))
                .alias("bottles"));
    Dataset<Row> minutes = seconds
        .groupBy(col("line"), date_trunc("minute", col("ts")).alias("minute_ts"))
        .agg(
            count(lit(1)).cast("int").alias("planned_seconds"),
            sum("any_stop").cast("int").alias("stopped"),
            sum("bottles").alias("bottles_total"));
    Dataset<Row> inspections = qc
        .groupBy(col("line"), date_trunc("minute", col("ts")).alias("minute_ts"))
        .agg(
            count(lit(1)).alias("qc_total"),
            sum(when(col("result").equalTo("OK"), 1L).otherwise(0L)).alias("bottles_ok"));
    Column run = col("planned_seconds").minus(col("stopped"));
    Column qcTotal = coalesce(col("qc_total"), lit(0L));
    Column availability = run.divide(col("planned_seconds"));
    Column performance = when(run.gt(0), col("bottles_total").divide(run.multiply(ratedSpeed))).otherwise(0.0);
    Column quality = when(qcTotal.gt(0), col("bottles_ok").divide(qcTotal)).otherwise(1.0);
    return minutes.join(inspections, using("line", "minute_ts"), "left")
        .select(
            col("line"),
            col("minute_ts"),
            col("planned_seconds"),
            run.cast("int").alias("run_seconds"),
            col("bottles_total"),
            coalesce(col("bottles_ok"), lit(0L)).alias("bottles_ok"),
            qcTotal.alias("qc_total"),
            availability.alias("availability"),
            performance.alias("performance"),
            quality.alias("quality"),
            availability.multiply(performance).multiply(quality).alias("oee"));
  }

  /** BR2 alerts recomputed from raw sensor readings: {@code target, ts, kind, value}. */
  static Dataset<Row> alertOracle(Dataset<Row> sensor, long stallSeconds) {
    WindowSpec byMachine = Window.partitionBy("machine_id").orderBy("ts");
    WindowSpec machineSoFar = byMachine.rowsBetween(Window.unboundedPreceding(), Window.currentRow());
    Dataset<Row> machines = sensor.select("machine_id", "ts", "state")
        .withColumn("prev", lag("state", 1).over(byMachine))
        .withColumn("stop_start", when(col("state").equalTo("STOP")
            .and(col("prev").isNull().or(col("prev").equalTo("RUN"))), col("ts")))
        .withColumn("since", max("stop_start").over(machineSoFar));
    Dataset<Row> stops = machines.where(col("prev").equalTo("RUN").and(col("state").equalTo("STOP")))
        .select(col("machine_id").alias("target"), col("ts"), lit(Br2Kinds.STOP).alias("kind"),
            lit(null).cast("double").alias("value"));
    Dataset<Row> resumes = machines.where(col("prev").equalTo("STOP").and(col("state").equalTo("RUN")))
        .select(col("machine_id").alias("target"), col("ts"), lit(Br2Kinds.RESUME).alias("kind"),
            unix_timestamp(col("ts")).minus(unix_timestamp(col("since"))).cast("double").alias("value"));

    WindowSpec byLine = Window.partitionBy("line").orderBy("ts");
    WindowSpec lineSoFar = byLine.rowsBetween(Window.unboundedPreceding(), Window.currentRow());
    Dataset<Row> lineSeconds = sensor.groupBy("line", "ts")
        .agg(
            max(when(col("state").equalTo("STOP"), 1).otherwise(0)).alias("any_stop"),
            max(when(col("machine_id").endsWith("-LABELER"), col("bottle_count"))).alias("counter"))
        // a second without a LABELER reading keeps the last counter, as the job's state does
        .withColumn("cnt", last(col("counter"), true).over(lineSoFar))
        .withColumn("prev_cnt", lag("cnt", 1).over(byLine))
        .withColumn("mark", col("any_stop").equalTo(1).or(col("cnt").isNotNull()
            .and(col("prev_cnt").isNull().or(col("cnt").notEqual(col("prev_cnt"))))))
        .withColumn("since", max(when(col("mark"), col("ts"))).over(lineSoFar))
        .withColumn("still", unix_timestamp(col("ts")).minus(unix_timestamp(col("since"))));
    Dataset<Row> stalls = lineSeconds
        .where(col("any_stop").equalTo(0).and(col("cnt").isNotNull()).and(col("still").gt(stallSeconds)))
        .groupBy("line", "since")
        .agg(min("ts").alias("ts"))
        .select(col("line").alias("target"), col("ts"), lit(Br2Kinds.STALL).alias("kind"),
            unix_timestamp(col("ts")).minus(unix_timestamp(col("since"))).cast("double").alias("value"));
    return stops.unionByName(resumes).unionByName(stalls);
  }

  /** Alert kinds of BR2, as written by {@code Br2StopAlerts}. */
  static final class Br2Kinds {
    static final String STOP = "MACHINE_STOP";
    static final String RESUME = "MACHINE_RESUME";
    static final String STALL = "LINE_STALL";

    private Br2Kinds() {}
  }

  /** The oracle minutes against the job's minutes (both {@code line, minute_ts, ...}). */
  static List<Metric> compareOee(Dataset<Row> oracle, Dataset<Row> actual) {
    Dataset<Row> o = oracle.select(col("line"), col("minute_ts"), col("planned_seconds").alias("o_planned"),
        col("run_seconds").alias("o_run"), col("bottles_total").alias("o_bottles"),
        col("bottles_ok").alias("o_ok"), col("qc_total").alias("o_qc"), col("availability").alias("o_a"),
        col("performance").alias("o_p"), col("quality").alias("o_q"), col("oee").alias("o_oee"));
    Dataset<Row> joined = o.join(actual, using("line", "minute_ts"), "full_outer").cache();
    long missing = joined.where(col("oee").isNull().and(col("o_oee").isNotNull())).count();
    long extra = joined.where(col("o_oee").isNull().and(col("oee").isNotNull())).count();
    Dataset<Row> both = joined.where(col("oee").isNotNull().and(col("o_oee").isNotNull()));
    long countMismatch = both.where(col("planned_seconds").notEqual(col("o_planned"))
        .or(col("run_seconds").notEqual(col("o_run")))
        .or(col("bottles_total").notEqual(col("o_bottles")))
        .or(col("bottles_ok").notEqual(col("o_ok")))
        .or(col("qc_total").notEqual(col("o_qc")))).count();
    Row errors = both.agg(
        max(abs(col("availability").minus(col("o_a")))),
        max(abs(col("performance").minus(col("o_p")))),
        max(abs(col("quality").minus(col("o_q")))),
        max(abs(col("oee").minus(col("o_oee")))),
        max(when(col("o_oee").gt(0), abs(col("oee").minus(col("o_oee"))).divide(col("o_oee"))).otherwise(0.0)))
        .first();
    long minutes = o.count();
    List<Metric> metrics = new ArrayList<>();
    metrics.add(new Metric("br1_minutes_oracle", "rows", minutes, "> 0", minutes > 0));
    metrics.add(new Metric("br1_minutes_missing", "rows", missing, "0", missing == 0));
    metrics.add(new Metric("br1_minutes_extra", "rows", extra, "0", extra == 0));
    metrics.add(new Metric("br1_count_mismatch", "rows", countMismatch, "0", countMismatch == 0));
    String[] names = {"availability", "performance", "quality", "oee"};
    for (int i = 0; i < names.length; i++) {
      double error = errors.isNullAt(i) ? 0.0 : errors.getDouble(i);
      metrics.add(new Metric("br1_" + names[i] + "_max_abs_error", "ratio", error, "<= 1e-6", error <= TOLERANCE));
    }
    double relative = errors.isNullAt(4) ? 0.0 : errors.getDouble(4);
    metrics.add(new Metric("br1_oee_max_rel_error", "ratio", relative, "< 0.001", relative < 0.001));
    joined.unpersist();
    return metrics;
  }

  /** The oracle alerts against the job's alerts (both {@code target, ts, kind, value}). */
  static List<Metric> compareAlerts(Dataset<Row> oracle, Dataset<Row> actual) {
    Dataset<Row> o = oracle.withColumnRenamed("value", "o_value").withColumn("in_oracle", lit(true));
    Dataset<Row> a = actual.select("target", "ts", "kind", "value").withColumn("in_job", lit(true));
    Dataset<Row> joined = o.join(a, using("target", "ts", "kind"), "full_outer").cache();
    List<Metric> metrics = new ArrayList<>();
    for (String kind : List.of(Br2Kinds.STOP, Br2Kinds.RESUME, Br2Kinds.STALL)) {
      Dataset<Row> ofKind = joined.where(col("kind").equalTo(kind));
      long expected = ofKind.where(col("in_oracle").isNotNull()).count();
      long missing = ofKind.where(col("in_job").isNull()).count();
      long extra = ofKind.where(col("in_oracle").isNull()).count();
      String name = kind.toLowerCase();
      metrics.add(new Metric("br2_" + name + "_oracle", "alerts", expected, ">= 0", true));
      metrics.add(new Metric("br2_" + name + "_missing", "alerts", missing, "0", missing == 0));
      metrics.add(new Metric("br2_" + name + "_extra", "alerts", extra, "0", extra == 0));
    }
    long valueMismatch = joined.where(col("in_oracle").isNotNull().and(col("in_job").isNotNull())
        .and(abs(coalesce(col("value"), lit(0.0)).minus(coalesce(col("o_value"), lit(0.0)))).gt(TOLERANCE)))
        .count();
    metrics.add(new Metric("br2_value_mismatch", "alerts", valueMismatch, "0", valueMismatch == 0));
    joined.unpersist();
    return metrics;
  }

  private static scala.collection.Seq<String> using(String... columns) {
    return JavaConverters.asScalaBufferConverter(Arrays.asList(columns)).asScala().toSeq();
  }

  @Override
  public void run(SparkSession spark) throws Exception {
    List<Path> manifests;
    try (Stream<Path> files = Files.list(Path.of(EVAL_DIR))) {
      manifests = files.filter(f -> f.getFileName().toString().matches("manifest.*\\.json")).sorted().toList();
    }
    if (manifests.isEmpty()) {
      throw new IllegalStateException(NAME + ": no manifest-*.json in " + EVAL_DIR + "; run eval/correctness.sh");
    }
    ObjectMapper json = new ObjectMapper();
    List<Row> ranges = new ArrayList<>();
    OffsetDateTime start = null;
    OffsetDateTime end = null;
    JsonNode first = null;
    MessageDigest sha = MessageDigest.getInstance("SHA-256");
    for (Path file : manifests) {
      sha.update(Files.readAllBytes(file));
      JsonNode manifest = json.readTree(file.toFile());
      first = first == null ? manifest : first;
      OffsetDateTime from = OffsetDateTime.parse(manifest.get("start_ts").asText());
      OffsetDateTime to = OffsetDateTime.parse(manifest.get("end_ts").asText());
      start = start == null || from.isBefore(start) ? from : start;
      end = end == null || to.isAfter(end) ? to : end;
      for (Iterator<Map.Entry<String, JsonNode>> topics = manifest.get("topics").fields(); topics.hasNext(); ) {
        Map.Entry<String, JsonNode> topic = topics.next();
        for (Iterator<Map.Entry<String, JsonNode>> keys = topic.getValue().fields(); keys.hasNext(); ) {
          Map.Entry<String, JsonNode> key = keys.next();
          ranges.add(RowFactory.create(topic.getKey(), key.getKey(), key.getValue().get("first_seq").asLong(),
              key.getValue().get("last_seq").asLong()));
        }
      }
    }
    Dataset<Row> expected = spark.createDataFrame(ranges, RANGES).cache();
    Column inRun = col("ts").geq(lit(Timestamp.from(start.toInstant())))
        .and(col("ts").lt(lit(Timestamp.from(end.toInstant()))));
    List<Metric> metrics = new ArrayList<>();

    // 1. Input completeness, per topic of the manifests
    for (Row topicRow : expected.select("topic").distinct().orderBy("topic").collectAsList()) {
      String topic = topicRow.getString(0);
      Dataset<Row> raw = rawOrEmpty(spark, topic);
      Dataset<Row> observed = raw.select(col(KEYS.get(topic)).alias("key"), col("seq_no"));
      Row total = completeness(observed, expected.where(col("topic").equalTo(topic)))
          .agg(sum("expected"), sum("received"), sum("missing"), sum("duplicates")).first();
      metrics.add(new Metric(topic + "_expected", "records", total.getLong(0), "> 0", total.getLong(0) > 0));
      metrics.add(new Metric(topic + "_received", "records", total.getLong(1), "= expected",
          total.getLong(1) == total.getLong(0)));
      metrics.add(new Metric(topic + "_missing", "records", total.getLong(2), "0", total.getLong(2) == 0));
      metrics.add(new Metric(topic + "_duplicates", "records", total.getLong(3), "0", total.getLong(3) == 0));
    }

    // 2. BR1, on the whole minutes of the run: a partial first or last minute also holds another run's seconds
    long fromMinute = Math.floorDiv(start.toEpochSecond() + 59, 60) * 60;
    long toMinute = Math.floorDiv(end.toEpochSecond(), 60) * 60;
    Column wholeMinutes = col("minute_ts").geq(lit(new Timestamp(fromMinute * 1000)))
        .and(col("minute_ts").lt(lit(new Timestamp(toMinute * 1000))));
    Dataset<Row> sensor = rawOrEmpty(spark, Schemas.SENSOR).cache();
    Dataset<Row> qc = rawOrEmpty(spark, Schemas.QC);
    Dataset<Row> oracle = oeeOracle(sensor, qc, RATED_SPEED).where(wholeMinutes);
    Dataset<Row> oee = cassandra(spark, "oee_by_line").where(wholeMinutes)
        .select("line", "minute_ts", "planned_seconds", "run_seconds", "bottles_total", "bottles_ok", "qc_total",
            "availability", "performance", "quality", "oee")
        .cache();
    // one reading per machine and second: every line has every second of the whole minutes
    long published = (long) first.get("lines").asInt() * Math.max(0, toMinute - fromMinute);
    long planned = oee.agg(coalesce(sum("planned_seconds"), lit(0L))).first().getLong(0);
    metrics.add(new Metric("br1_planned_seconds_vs_published", "seconds", planned - published, "0",
        published > 0 && planned == published));
    metrics.addAll(compareOee(oracle, oee));

    // 3. BR2
    Dataset<Row> alertsOracle = alertOracle(sensor, STALL_SECONDS).where(inRun);
    Dataset<Row> alerts = cassandra(spark, "alerts").where(col("br").equalTo("BR2").and(inRun));
    metrics.addAll(compareAlerts(alertsOracle, alerts));

    String solution = Config.KEYSPACE.equals("plant_b") ? "B" : "A";
    String runId = DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss")
        .format(start.atZoneSameInstant(ZoneId.of(Config.PLANT_TZ)));
    Path out = Path.of(RESULTS_DIR, "correctness-" + solution + "-" + runId + ".csv");
    Files.createDirectories(out.getParent());
    String context = String.join(",", "data correctness", solution, runId,
        String.valueOf(first.get("lines").asInt() * 4), first.get("scenario").asText(),
        HexFormat.of().formatHex(sha.digest()), first.get("git_sha").asText(), "");
    String method = "bash eval/correctness.sh " + solution;
    boolean all = true;
    try (BufferedWriter writer = Files.newBufferedWriter(out, StandardCharsets.UTF_8)) {
      writer.write(CSV_HEADER + "\n");
      for (Metric metric : metrics) {
        all &= metric.pass();
        writer.write(String.join(",", context, metric.metric(), metric.unit(), format(metric.observed()),
            metric.target(), metric.pass() ? "PASS" : "FAIL", method, out.toString().replace('\\', '/')) + "\n");
        System.out.printf("%-36s %14s  %-10s %s%n", metric.metric(), format(metric.observed()), metric.target(),
            metric.pass() ? "PASS" : "FAIL");
      }
    }
    System.out.printf("%s: solution %s, run %s, %s -> %s%n", NAME, solution, runId, all ? "PASS" : "FAIL", out);
  }

  private static String format(double value) {
    return value == Math.rint(value) && Math.abs(value) < 1e15 ? String.valueOf((long) value) : String.valueOf(value);
  }

  /** The raw Parquet of {@code topic}; empty when no record of it ever arrived (only {@code _spark_metadata}). */
  private static Dataset<Row> rawOrEmpty(SparkSession spark, String topic) throws IOException {
    Path path = Path.of(Config.PARQUET_ROOT, topic);
    boolean hasData = false;
    if (Files.isDirectory(path)) {
      try (Stream<Path> files = Files.walk(path)) {
        hasData = files.anyMatch(f -> f.getFileName().toString().endsWith(".parquet"));
      }
    }
    if (!hasData) {
      return spark.createDataFrame(List.of(), Schemas.of(topic));
    }
    return spark.read().parquet(path.toString());
  }

  private static Dataset<Row> cassandra(SparkSession spark, String table) {
    return spark.read()
        .format("org.apache.spark.sql.cassandra")
        .option("keyspace", Config.KEYSPACE)
        .option("table", table)
        .load();
  }
}
