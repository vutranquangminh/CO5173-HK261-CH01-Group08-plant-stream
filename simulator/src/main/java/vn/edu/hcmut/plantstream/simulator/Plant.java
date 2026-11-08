package vn.edu.hcmut.plantstream.simulator;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;

/** Lines {@code L1..Ln}, each with 4 machines {@code L<n>-<TYPE>}; one {@link #step} per simulated second. */
public final class Plant {
  public static final List<String> MACHINE_TYPES = List.of("MIXER", "FILLER", "CAPPER", "LABELER");
  private static final List<String> SIGNALS = List.of("vibration", "temp", "pressure", "current");

  private final Scenario.PlantConfig config;
  private final SignalProfile profile;
  private final List<Line> lines = new ArrayList<>();
  private final Map<String, Line> linesById = new LinkedHashMap<>();
  private final Map<String, Machine> machinesById = new LinkedHashMap<>();

  public Plant(Scenario.PlantConfig config) {
    this(config, null);
  }

  /** With {@code profile} (may be null) as the running signals instead of the constant means. */
  public Plant(Scenario.PlantConfig config, SignalProfile profile) {
    this.config = config;
    this.profile = profile;
    for (int n = 1; n <= config.lines; n++) {
      String lineId = "L" + n;
      List<Machine> machines = new ArrayList<>();
      for (String type : MACHINE_TYPES) {
        Machine machine = new Machine(lineId, type);
        machines.add(machine);
        machinesById.put(machine.id(), machine);
      }
      Line line = new Line(lineId, machines);
      lines.add(line);
      linesById.put(lineId, line);
    }
  }

  public List<Line> lines() {
    return Collections.unmodifiableList(lines);
  }

  /** The line, or null when it does not exist. */
  public Line line(String id) {
    return linesById.get(id);
  }

  /** The machine, or null when it does not exist. */
  public Machine machine(String id) {
    return machinesById.get(id);
  }

  public Map<String, Machine> machines() {
    return Collections.unmodifiableMap(machinesById);
  }

  void step(long tick, List<Scenario.Event> active, Random random) {
    step(tick, (int) (tick % SignalProfile.DAY_SECONDS), active, random);
  }

  /**
   * Applies the active events of second {@code tick}: machine states first, then bottle flow, then signals.
   * {@code secondOfDay} (plant time) picks the seed profile second.
   */
  void step(long tick, int secondOfDay, List<Scenario.Event> active, Random random) {
    for (Line line : lines) {
      boolean jammed = false;
      double speedFactor = 1.0;
      for (Scenario.Event event : active) {
        if (line.id().equals(event.line)) {
          jammed |= Scenario.Event.JAM.equals(event.type);
          if (Scenario.Event.SLOW.equals(event.type)) {
            speedFactor *= event.factor;
          }
        }
      }
      for (Machine machine : line.machines()) {
        machine.stepState(stoppedBy(machine, active), config, random);
      }
      line.flow(jammed, speedFactor, config, random);
      for (Machine machine : line.machines()) {
        double[] seed = profile == null ? null : profile.at(machine.line(), machine.type(), secondOfDay);
        machine.updateSignals(drift(machine, tick, active), shift(machine, active), seed, random);
      }
    }
  }

  private static boolean stoppedBy(Machine machine, List<Scenario.Event> active) {
    for (Scenario.Event event : active) {
      if (Scenario.Event.STOP.equals(event.type) && machine.id().equals(event.machine)) {
        return true;
      }
    }
    return false;
  }

  /** Same drift as {@code SampleProducer --degrade}: rate times the seconds since the event started. */
  private static double drift(Machine machine, long tick, List<Scenario.Event> active) {
    double drift = 0.0;
    for (Scenario.Event event : active) {
      if (Scenario.Event.DEGRADE.equals(event.type) && machine.id().equals(event.machine)) {
        drift += event.rate * (tick - event.at);
      }
    }
    return drift;
  }

  private static double[] shift(Machine machine, List<Scenario.Event> active) {
    double[] shift = new double[SIGNALS.size()];
    for (Scenario.Event event : active) {
      if (Scenario.Event.SHIFT.equals(event.type) && machine.id().equals(event.machine)) {
        shift[SIGNALS.indexOf(event.signal)] += event.delta;
      }
    }
    return shift;
  }
}
