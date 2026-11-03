package vn.edu.hcmut.plantstream.simulator;

import java.util.Collections;
import java.util.List;
import java.util.Random;

/**
 * A bottling line: MIXER, FILLER, CAPPER and LABELER in series without buffers.
 *
 * <p>Bottles flow only while every machine runs and the line is not jammed; then all four counters advance by the
 * same number of bottles. When one machine stops, the others still report RUN but their counters stand still, as
 * on a real line where the neighbours of a stopped machine are blocked or starved.
 */
public final class Line {
  private final String id;
  private final List<Machine> machines;
  private boolean flowing;
  private long bottlesThisTick;
  private double fraction;

  Line(String id, List<Machine> machines) {
    this.id = id;
    this.machines = Collections.unmodifiableList(machines);
  }

  public String id() {
    return id;
  }

  /** Machines in flow order: MIXER, FILLER, CAPPER, LABELER. */
  public List<Machine> machines() {
    return machines;
  }

  public Machine machine(String type) {
    for (Machine machine : machines) {
      if (machine.type().equals(type)) {
        return machine;
      }
    }
    throw new IllegalArgumentException("no " + type + " on line " + id);
  }

  /** True when bottles moved during this second. */
  public boolean flowing() {
    return flowing;
  }

  /** Bottles that left the line during this second (the LABELER increment). */
  public long bottlesThisTick() {
    return bottlesThisTick;
  }

  /** Cumulative bottles that left the line: the LABELER counter. */
  public long bottleCount() {
    return machines.get(machines.size() - 1).bottleCount();
  }

  /** Advances the bottle flow by one second; machine states are already updated for this second. */
  void flow(boolean jammed, double speedFactor, Scenario.PlantConfig config, Random random) {
    flowing = !jammed;
    for (Machine machine : machines) {
      flowing &= machine.running();
    }
    bottlesThisTick = 0;
    if (!flowing) {
      return;
    }
    double rate = config.ratedSpeed * config.speed * speedFactor * (1 + 0.02 * random.nextGaussian());
    fraction += Math.min(Math.max(rate, 0.0), config.ratedSpeed);
    bottlesThisTick = (long) fraction;
    fraction -= bottlesThisTick;
    for (Machine machine : machines) {
      machine.addBottles(bottlesThisTick);
    }
  }
}
