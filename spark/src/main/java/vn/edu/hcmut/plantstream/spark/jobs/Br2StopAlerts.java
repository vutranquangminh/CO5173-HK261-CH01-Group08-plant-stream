package vn.edu.hcmut.plantstream.spark.jobs;

import java.io.Serializable;
import java.sql.Date;
import java.sql.Timestamp;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.spark.api.java.function.FlatMapGroupsWithStateFunction;
import org.apache.spark.api.java.function.MapFunction;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Encoders;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.catalyst.expressions.GenericRowWithSchema;
import org.apache.spark.sql.streaming.GroupStateTimeout;
import org.apache.spark.sql.streaming.OutputMode;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import vn.edu.hcmut.plantstream.spark.Config;
import vn.edu.hcmut.plantstream.spark.Job;
import vn.edu.hcmut.plantstream.spark.Schemas;
import vn.edu.hcmut.plantstream.spark.Streams;

/**
 * BR2 machine stop alerts: sensor-readings -> one state machine per line -> shared table {@code alerts}.
 *
 * <ul>
 *   <li>{@code MACHINE_STOP} (WARN, target = machine): a machine goes from RUN to STOP.
 *   <li>{@code MACHINE_RESUME} (INFO, target = machine): it runs again; {@code value} = seconds stopped.
 *   <li>{@code LINE_STALL} (CRITICAL, target = line): every machine reports RUN but the line counter (LABELER
 *       {@code bottle_count}) has not increased for more than {@code STALL_SECONDS} (10): a jam the state flags miss.
 * </ul>
 *
 * <p>The state is kept per line, not per machine: when one machine stops, its neighbours report RUN with a still
 * counter (blocked or starved), and only the line view can tell that this is not a stall. Alerts are emitted as soon
 * as the micro-batch holding the reading runs ({@code append} mode, no window to close); {@code ts} is the event time
 * of that reading, so {@code write_ts - ts} is the alert latency.
 */
public final class Br2StopAlerts implements Job {
  public static final String NAME = "br2_stop_alerts";
  static final String TABLE = "alerts";
  static final String BR = "BR2";
  static final String MACHINE_STOP = "MACHINE_STOP";
  static final String MACHINE_RESUME = "MACHINE_RESUME";
  static final String LINE_STALL = "LINE_STALL";
  /** Seconds without a new bottle, while every machine of the line reports RUN, before the line is stalled. */
  static final long STALL_SECONDS = Long.parseLong(Config.env("STALL_SECONDS", "10"));
  /** The machine whose counter is the line output. */
  static final String OUTPUT_MACHINE = "-LABELER";

  /** Columns of {@code alerts} except {@code write_ts}, which the sink adds. */
  static final StructType ALERT_SCHEMA = new StructType()
      .add("target", DataTypes.StringType)
      .add("day", DataTypes.DateType)
      .add("ts", DataTypes.TimestampType)
      .add("kind", DataTypes.StringType)
      .add("br", DataTypes.StringType)
      .add("severity", DataTypes.StringType)
      .add("message", DataTypes.StringType)
      .add("value", DataTypes.DoubleType)
      .add("threshold", DataTypes.DoubleType);

  /** What the job remembers about one line between micro-batches; kept in the state store and checkpointed. */
  public static final class LineState implements Serializable {
    private static final long serialVersionUID = 1L;
    Map<String, Boolean> running = new HashMap<>();
    Map<String, Long> stopSinceMs = new HashMap<>();
    Map<String, Long> lastMs = new HashMap<>();
    long counter = -1;
    long counterChangedMs;
    boolean stallOpen;
  }

  public static Dataset<Row> transform(Dataset<Row> sensor, long stallSeconds) {
    String zone = Config.PLANT_TZ;
    FlatMapGroupsWithStateFunction<String, Row, LineState, Row> step = (line, readings, group) -> {
      LineState state = group.exists() ? group.get() : new LineState();
      List<Row> batch = new ArrayList<>();
      readings.forEachRemaining(batch::add);
      List<Row> alerts = detect(line, batch, state, stallSeconds, ZoneId.of(zone));
      group.update(state);
      return alerts.iterator();
    };
    return sensor
        .select("ts", "line", "machine_id", "state", "bottle_count")
        .withWatermark("ts", Config.WATERMARK)
        .groupByKey((MapFunction<Row, String>) row -> row.getAs("line"), Encoders.STRING())
        .flatMapGroupsWithState(step, OutputMode.Append(), Encoders.kryo(LineState.class),
            Encoders.row(ALERT_SCHEMA), GroupStateTimeout.NoTimeout());
  }

  /**
   * Applies the readings of one line from one micro-batch to its state, in event-time order, and returns the
   * alerts they raise. A reading not newer than the last one of its machine (a replay or a late record) is skipped,
   * so the same input never raises the same alert twice.
   *
   * <p>Machine rules run per reading; the line rule runs once per second, after every reading of that second, so
   * the order of the machines within a second never matters. A second whose readings straddle two micro-batches is
   * checked in both; that can only bring a stall forward by the part of a second still to come.
   */
  static List<Row> detect(String line, List<Row> readings, LineState state, long stallSeconds, ZoneId zone) {
    List<Row> sorted = new ArrayList<>(readings);
    sorted.sort(Comparator.comparing((Row r) -> r.<Timestamp>getAs("ts"))
        .thenComparing(r -> r.<String>getAs("machine_id")));
    List<Row> alerts = new ArrayList<>();
    boolean applied = false;
    for (int i = 0; i < sorted.size(); i++) {
      Row reading = sorted.get(i);
      String machine = reading.getAs("machine_id");
      Timestamp ts = reading.getAs("ts");
      long ms = ts.getTime();
      boolean lastOfSecond = i + 1 == sorted.size() || sorted.get(i + 1).<Timestamp>getAs("ts").getTime() != ms;
      Long last = state.lastMs.get(machine);
      if (last != null && ms <= last) {
        if (lastOfSecond && applied) {
          lineRule(line, ts, state, stallSeconds, zone, alerts);
        }
        applied &= !lastOfSecond;
        continue;
      }
      state.lastMs.put(machine, ms);
      applied = true;

      boolean running = "RUN".equals(reading.getAs("state"));
      Boolean wasRunning = state.running.put(machine, running);
      if (!running && !Boolean.FALSE.equals(wasRunning)) {
        state.stopSinceMs.put(machine, ms);
        // the first reading of a machine may already be STOP: its stop time is unknown, so no alert
        if (wasRunning != null) {
          alerts.add(alert(machine, ts, MACHINE_STOP, "WARN", machine + " stopped", null, null, zone));
        }
      } else if (running && Boolean.FALSE.equals(wasRunning)) {
        Long since = state.stopSinceMs.remove(machine);
        Double seconds = since == null ? null : (ms - since) / 1000.0;
        String message = machine + " running again" + (seconds == null ? "" : " after " + Math.round(seconds) + " s");
        alerts.add(alert(machine, ts, MACHINE_RESUME, "INFO", message, seconds, null, zone));
      }

      if (machine.endsWith(OUTPUT_MACHINE)) {
        long count = reading.<Long>getAs("bottle_count");
        if (count != state.counter) {
          state.counter = count;
          state.counterChangedMs = ms;
          state.stallOpen = false;
        }
      }
      if (lastOfSecond) {
        lineRule(line, ts, state, stallSeconds, zone, alerts);
        applied = false;
      }
    }
    return alerts;
  }

  /** LINE_STALL at second {@code ts}, once the states and the counter of that second are applied. */
  private static void lineRule(String line, Timestamp ts, LineState state, long stallSeconds, ZoneId zone,
      List<Row> alerts) {
    long ms = ts.getTime();
    if (state.running.containsValue(false)) {
      // a stopped machine explains a still counter; the stall clock restarts once every machine runs
      state.counterChangedMs = ms;
      state.stallOpen = false;
    } else if (state.counter >= 0 && !state.stallOpen && ms - state.counterChangedMs > stallSeconds * 1000) {
      state.stallOpen = true;
      double still = (ms - state.counterChangedMs) / 1000.0;
      String message = line + " made no bottle for " + Math.round(still) + " s while every machine reports RUN";
      alerts.add(alert(line, ts, LINE_STALL, "CRITICAL", message, still, (double) stallSeconds, zone));
    }
  }

  private static Row alert(String target, Timestamp ts, String kind, String severity, String message,
      Double value, Double threshold, ZoneId zone) {
    Date day = Date.valueOf(ts.toInstant().atZone(zone).toLocalDate());
    Object[] values = {target, day, ts, kind, BR, severity, message, value, threshold};
    return new GenericRowWithSchema(values, ALERT_SCHEMA);
  }

  @Override
  public void run(SparkSession spark) throws Exception {
    Dataset<Row> sensor = Streams.readTopic(spark, Schemas.SENSOR);
    Streams.awaitAll(spark,
        List.of(Streams.startCassandra(transform(sensor, STALL_SECONDS), NAME, TABLE, "append")));
  }
}
