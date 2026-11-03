package vn.edu.hcmut.plantstream.simulator;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Instant;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Turns generator fields into contract records: adds {@code ts} and {@code seq_no}, serialises to JSON and hands
 * the record to the sink.
 *
 * <p>{@code seq_no} starts at 1 and increases by 1 per (topic, key), and continues across restarts through
 * {@link SimState}; the correctness checker counts loss and duplicates from it.
 */
public final class Emitter {
  /** Contract format of every timestamp: ISO-8601 with milliseconds and the plant offset. */
  public static final DateTimeFormatter TS = DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSSXXX");

  private final ObjectMapper json = new ObjectMapper();
  private final Sink sink;
  private final SimState state;
  private final Manifest manifest;
  private final ZoneId zone;
  private String ts;

  Emitter(Sink sink, SimState state, Manifest manifest, ZoneId zone) {
    this.sink = sink;
    this.state = state;
    this.manifest = manifest;
    this.zone = zone;
  }

  void begin(Tick tick) {
    ts = TS.format(tick.ts());
  }

  /**
   * Publishes one record keyed by {@code key}. Values may be {@link OffsetDateTime}, {@link Instant} or
   * {@link LocalDate}; they are written in the contract format.
   */
  public void emit(String topic, String key, Map<String, Object> fields) {
    if (fields.containsKey("ts") || fields.containsKey("seq_no")) {
      throw new IllegalArgumentException("ts and seq_no are set by the simulator core, not by generators");
    }
    long seq = state.nextSeq(topic, key);
    Map<String, Object> record = new LinkedHashMap<>();
    record.put("ts", ts);
    record.put("seq_no", seq);
    for (Map.Entry<String, Object> field : fields.entrySet()) {
      record.put(field.getKey(), format(field.getValue()));
    }
    String value;
    try {
      value = json.writeValueAsString(record);
    } catch (JsonProcessingException e) {
      throw new IllegalStateException("cannot serialise a " + topic + " record", e);
    }
    if (sink.send(topic, key, value)) {
      manifest.record(topic, key, seq);
    }
  }

  private Object format(Object value) {
    if (value instanceof OffsetDateTime time) {
      return TS.format(time.atZoneSameInstant(zone));
    }
    if (value instanceof Instant instant) {
      return TS.format(instant.atZone(zone));
    }
    if (value instanceof LocalDate date) {
      return date.toString();
    }
    return value;
  }
}
