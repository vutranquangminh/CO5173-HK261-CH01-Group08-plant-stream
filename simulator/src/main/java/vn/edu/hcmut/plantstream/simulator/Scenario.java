package vn.edu.hcmut.plantstream.simulator;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

/**
 * A demo scenario read from {@code simulator/scenarios/<name>.yaml}: plant parameters plus timed events.
 *
 * <p>Keys are snake_case ({@code rated_speed}, {@code mtbf_seconds}); unknown keys fail the load so a typo never
 * silently disables an event. Event times are seconds since the start of the run.
 */
public final class Scenario {
  public String name = "default";
  public String description = "";
  /** Run length in seconds; 0 runs until Ctrl+C. */
  public long seconds = 0;
  /** Seed of every random draw, so a fast run with the same scenario produces the same records. */
  public long seed = 8;
  /** Generators to run, in order; empty runs every generator registered in {@code Generators}. */
  public List<String> generators = new ArrayList<>();
  public PlantConfig plant = new PlantConfig();
  public List<Event> events = new ArrayList<>();

  /** Plant layout and the random stop model. */
  public static final class PlantConfig {
    /** Lines of 4 machines each: 3 for the demo, 12 or 30 for the 48 and 120 machine throughput runs. */
    public int lines = 3;
    /** Rated speed of a line in bottles per second (36,000 bottles/hour). */
    public double ratedSpeed = 10;
    /** Mean actual speed as a fraction of the rated speed while the line flows (performance loss). */
    public double speed = 0.95;
    /** Random stops per machine with exponential time between failures and time to repair. */
    public boolean randomStops = true;
    public double mtbfSeconds = 7200;
    public double mttrSeconds = 60;
  }

  /**
   * One timed event, active from {@code at} for {@code duration} seconds (0 = until the end of the run).
   *
   * <ul>
   *   <li>{@code stop}: {@code machine} is in STOP.
   *   <li>{@code jam}: every machine of {@code line} reports RUN but no bottle moves (a silent stop).
   *   <li>{@code slow}: {@code line} runs at {@code factor} times its normal speed.
   *   <li>{@code degrade}: {@code machine} drifts by {@code rate} per second (vibration, temp, current rise).
   *   <li>{@code shift}: {@code signal} of {@code machine} moves by {@code delta} while it runs.
   *   <li>{@code param}: sets {@code key} to {@code value} for the plugins ({@code Tick.param}).
   * </ul>
   */
  public static final class Event {
    public static final String STOP = "stop";
    public static final String JAM = "jam";
    public static final String SLOW = "slow";
    public static final String DEGRADE = "degrade";
    public static final String SHIFT = "shift";
    public static final String PARAM = "param";
    static final Set<String> TYPES = Set.of(STOP, JAM, SLOW, DEGRADE, SHIFT, PARAM);
    static final Set<String> SIGNALS = Set.of("vibration", "temp", "pressure", "current");

    public long at;
    public long duration;
    public String type;
    public String machine;
    public String line;
    public String signal;
    public double factor = 1.0;
    public double rate;
    public double delta;
    public String key;
    public double value;

    public boolean activeAt(long tick) {
      return tick >= at && (duration == 0 || tick < at + duration);
    }
  }

  private static final ObjectMapper YAML = new ObjectMapper(new YAMLFactory())
      .setPropertyNamingStrategy(PropertyNamingStrategies.SNAKE_CASE)
      .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, true);

  public static Scenario load(Path path) throws IOException {
    Scenario scenario = YAML.readValue(path.toFile(), Scenario.class);
    if (scenario.events == null) {
      scenario.events = new ArrayList<>();
    }
    if (scenario.generators == null) {
      scenario.generators = new ArrayList<>();
    }
    if (scenario.plant == null) {
      scenario.plant = new PlantConfig();
    }
    return scenario;
  }

  /** Events active at {@code tick}. */
  public List<Event> activeAt(long tick) {
    List<Event> active = new ArrayList<>();
    for (Event event : events) {
      if (event.activeAt(tick)) {
        active.add(event);
      }
    }
    return active;
  }

  /** Fails on an unknown event type, machine, line or signal, before anything is published. */
  public void validate(Plant plant) {
    if (plant.lines().isEmpty() || this.plant.ratedSpeed <= 0 || this.plant.mtbfSeconds <= 0) {
      throw new IllegalArgumentException("scenario " + name + ": lines, rated_speed and mtbf_seconds must be > 0");
    }
    for (Event event : events) {
      String where = "scenario " + name + ", event at " + event.at + "s: ";
      if (event.type == null || !Event.TYPES.contains(event.type)) {
        throw new IllegalArgumentException(where + "type must be one of " + Event.TYPES + ", got " + event.type);
      }
      switch (event.type) {
        case Event.STOP, Event.DEGRADE -> requireMachine(plant, event, where);
        case Event.SHIFT -> {
          requireMachine(plant, event, where);
          if (event.signal == null || !Event.SIGNALS.contains(event.signal)) {
            throw new IllegalArgumentException(where + "signal must be one of " + Event.SIGNALS);
          }
        }
        case Event.JAM, Event.SLOW -> {
          if (event.line == null || plant.line(event.line) == null) {
            throw new IllegalArgumentException(where + "unknown line " + event.line);
          }
        }
        default -> {
          if (event.key == null || event.key.isBlank()) {
            throw new IllegalArgumentException(where + "param needs a key");
          }
        }
      }
    }
  }

  private static void requireMachine(Plant plant, Event event, String where) {
    if (event.machine == null || plant.machine(event.machine) == null) {
      throw new IllegalArgumentException(where + "unknown machine " + event.machine);
    }
  }
}
