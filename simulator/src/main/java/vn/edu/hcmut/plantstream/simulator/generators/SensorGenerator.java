package vn.edu.hcmut.plantstream.simulator.generators;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Random;
import vn.edu.hcmut.plantstream.simulator.Emitter;
import vn.edu.hcmut.plantstream.simulator.Generator;
import vn.edu.hcmut.plantstream.simulator.Line;
import vn.edu.hcmut.plantstream.simulator.Machine;
import vn.edu.hcmut.plantstream.simulator.Tick;

/**
 * {@code sensor-readings}: one record per machine per second, keyed by {@code machine_id}.
 *
 * <p>The plant draws the signals, so other generators read the same values that are published here.
 */
public final class SensorGenerator implements Generator {
  public static final String TOPIC = "sensor-readings";

  public SensorGenerator(Random random) {
    // no randomness of its own
  }

  @Override
  public void tick(Tick tick, Emitter out) {
    for (Line line : tick.lines()) {
      for (Machine machine : line.machines()) {
        Map<String, Object> fields = new LinkedHashMap<>();
        fields.put("line", machine.line());
        fields.put("machine_id", machine.id());
        fields.put("state", machine.state());
        fields.put("bottle_count", machine.bottleCount());
        fields.put("vibration", machine.vibration());
        fields.put("temp", machine.temp());
        fields.put("pressure", machine.pressure());
        fields.put("current", machine.current());
        out.emit(TOPIC, machine.id(), fields);
      }
    }
  }
}
