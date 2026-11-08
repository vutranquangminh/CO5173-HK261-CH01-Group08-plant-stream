package vn.edu.hcmut.plantstream.simulator;

/**
 * A topic generator plugged into the simulator; register it in {@code generators.Generators}.
 *
 * <p>The core owns the clock, {@code ts} and {@code seq_no}: a generator only decides which records happen in a
 * second and emits their fields. Its constructor receives its own seeded {@code Random}, so a run is reproducible.
 */
public interface Generator {
  /** Optional persistent plugin state; existing stateless generators need no changes. */
  default void restore(java.util.Map<String, Double> state) {}
  default java.util.Map<String, Double> checkpoint() { return java.util.Map.of(); }
  /** Called once per simulated second, in registration order, after the plant state of that second is set. */
  void tick(Tick tick, Emitter out);
}
