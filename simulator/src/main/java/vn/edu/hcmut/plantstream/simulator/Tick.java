package vn.edu.hcmut.plantstream.simulator;

import java.time.OffsetDateTime;
import java.util.List;
import java.util.Map;

/**
 * Read-only view of one simulated second, passed to every generator after the plant has moved.
 *
 * <p>All generators see the same clock and the same machine states, so QC results can follow the filler pressure
 * and inventory consumption can follow the bottles that left each line.
 */
public final class Tick {
  private final long number;
  private final OffsetDateTime ts;
  private final Plant plant;
  private final Map<String, Double> params;
  private final String scenario;

  Tick(long number, OffsetDateTime ts, Plant plant, Map<String, Double> params, String scenario) {
    this.number = number;
    this.ts = ts;
    this.plant = plant;
    this.params = params;
    this.scenario = scenario;
  }

  /** Seconds since the start of this run, from 0. */
  public long number() {
    return number;
  }

  /** Event time of this second in the plant time zone; the core writes it as {@code ts} of every record. */
  public OffsetDateTime ts() {
    return ts;
  }

  public List<Line> lines() {
    return plant.lines();
  }

  public Line line(String id) {
    return plant.line(id);
  }

  public Machine machine(String id) {
    return plant.machine(id);
  }

  /** Value of a {@code param} event active in this second, or {@code fallback}. */
  public double param(String key, double fallback) {
    return params.getOrDefault(key, fallback);
  }

  public String scenario() {
    return scenario;
  }
}
