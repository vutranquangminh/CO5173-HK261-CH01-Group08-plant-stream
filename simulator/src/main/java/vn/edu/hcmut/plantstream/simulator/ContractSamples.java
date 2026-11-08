package vn.edu.hcmut.plantstream.simulator;

import java.nio.file.Path;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.atomic.AtomicBoolean;
import vn.edu.hcmut.plantstream.simulator.contract.ExampleQuality;
import vn.edu.hcmut.plantstream.simulator.generators.SupplyGenerator;
import vn.edu.hcmut.plantstream.simulator.generators.SensorGenerator;

/**
 * Regenerates {@code contracts/samples/<topic>.jsonl}: one simulated day from 2026-11-02 00:00 plant time, at most
 * {@link #LIMIT} records per topic, the same bytes on every run.
 *
 * <p>{@code sensor-readings} comes from the real generator; the four other topics come from the examples in
 * {@code contract/} until their generators (#15, #24) are registered, then switch them here. Run with
 * {@code make samples}.
 */
public final class ContractSamples {
  static final long LIMIT = 1000;
  static final long SECONDS = 86_400;
  static final OffsetDateTime START = OffsetDateTime.parse("2026-11-02T00:00:00+07:00");

  private ContractSamples() {}

  public static void main(String[] args) throws Exception {
    Path dir = Path.of(args.length > 0 ? args[0] : "contracts/samples");
    Manifest manifest = write(dir, SECONDS);
    System.out.printf("wrote %s to %s%n", manifest.counts(), dir);
  }

  static Manifest write(Path dir, long seconds) throws Exception {
    Scenario scenario = new Scenario();
    scenario.name = "contract-samples";
    scenario.seconds = seconds;
    Map<String, Generator> generators = new LinkedHashMap<>();
    generators.put("sensor", new SensorGenerator(new Random(scenario.seed)));
    generators.put("quality", new ExampleQuality(new Random(scenario.seed + 1)));
    generators.put("supply", new SupplyGenerator(new Random(scenario.seed + 2)));
    Simulator simulator = new Simulator(scenario, ZoneId.of("Asia/Ho_Chi_Minh"), generators);
    try (JsonlSink sink = new JsonlSink(dir, LIMIT)) {
      return simulator.run(sink, SimState.load("none"), START, true, new AtomicBoolean());
    }
  }
}
