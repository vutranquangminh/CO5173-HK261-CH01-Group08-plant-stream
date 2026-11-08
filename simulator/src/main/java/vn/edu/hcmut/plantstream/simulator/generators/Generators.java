package vn.edu.hcmut.plantstream.simulator.generators;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.function.Function;
import vn.edu.hcmut.plantstream.simulator.Generator;

/** Registry of topic generators; each owner adds one line here (see {@code simulator/README.md}). */
public final class Generators {
  /** Generator name (used in scenario {@code generators:} and {@code --generators}) to factory, in tick order. */
  public static final Map<String, Function<Random, Generator>> ALL = all();

  private Generators() {}

  private static Map<String, Function<Random, Generator>> all() {
    Map<String, Function<Random, Generator>> all = new LinkedHashMap<>();
    all.put("sensor", SensorGenerator::new); // sensor-readings, Trịnh Hoàng Anh (#3)
    // all.put("quality", QualityGenerator::new); // qc-results, mes-batches, @banhca02 (#15)
    all.put("supply", SupplyGenerator::new);      // erp-inventory, production-plan, @thien-nhat (#24)
    return Collections.unmodifiableMap(all);
  }

  /** Creates the named generators ({@code names} empty = all), each with its own seeded {@code Random}. */
  public static Map<String, Generator> create(List<String> names, long seed) {
    List<String> selected = names.isEmpty() ? new ArrayList<>(ALL.keySet()) : names;
    Map<String, Generator> generators = new LinkedHashMap<>();
    for (String name : selected) {
      Function<Random, Generator> factory = ALL.get(name);
      if (factory == null) {
        throw new IllegalArgumentException("unknown generator " + name + "; registered: " + ALL.keySet());
      }
      generators.put(name, factory.apply(new Random(seed * 31 + name.hashCode())));
    }
    return generators;
  }
}
