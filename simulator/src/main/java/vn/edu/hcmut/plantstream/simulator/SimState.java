package vn.edu.hcmut.plantstream.simulator;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import java.io.IOException;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.TreeMap;

/**
 * State that must survive a simulator restart: the last {@code seq_no} per (topic, key), the machine bottle
 * counters and the next event second.
 *
 * <p>Without it a restart would reuse sequence numbers with new payloads (the supply job rejects that) and reset
 * the cumulative counters (BR1 would count negative bottles). Stored as JSON at {@code data/simulator/state.json};
 * {@code --state none} keeps it in memory only, for reproducible samples and fixtures.
 */
public final class SimState {
  private static final ObjectMapper JSON = new ObjectMapper().enable(SerializationFeature.INDENT_OUTPUT);

  /** Serialised form; public fields for Jackson. */
  public static final class Data {
    public long nextEpochSecond;
    public TreeMap<String, Long> seq = new TreeMap<>();
    public TreeMap<String, Long> counters = new TreeMap<>();
    public TreeMap<String, java.util.Map<String, Double>> plugins = new TreeMap<>();
  }

  private final Path path;
  private final Data data;

  private SimState(Path path, Data data) {
    this.path = path;
    this.data = data;
  }

  /** Loads {@code location}, or starts empty when it does not exist; {@code "none"} disables persistence. */
  public static SimState load(String location) throws IOException {
    if (location == null || location.equals("none")) {
      return new SimState(null, new Data());
    }
    Path path = Path.of(location);
    if (!Files.exists(path)) {
      return new SimState(path, new Data());
    }
    return new SimState(path, JSON.readValue(path.toFile(), Data.class));
  }

  public long nextSeq(String topic, String key) {
    return data.seq.merge(topic + "|" + key, 1L, Long::sum);
  }

  public long lastSeq(String topic, String key) {
    return data.seq.getOrDefault(topic + "|" + key, 0L);
  }

  /** Epoch second the next run must start at or after, 0 when unknown. */
  public long nextEpochSecond() {
    return data.nextEpochSecond;
  }

  void restoreCounters(Plant plant) {
    for (Machine machine : plant.machines().values()) {
      Long count = data.counters.get(machine.id());
      if (count != null) {
        machine.restoreCounter(count);
      }
    }
  }

  void restorePlugins(java.util.Map<String, Generator> generators) {
    generators.forEach((name, generator) -> generator.restore(data.plugins.getOrDefault(name, java.util.Map.of())));
  }

  void checkpointPlugins(java.util.Map<String, Generator> generators) {
    generators.forEach((name, generator) -> data.plugins.put(name, new TreeMap<>(generator.checkpoint())));
  }

  /** Records the plant counters and the next second, then writes the file atomically. */
  void save(Plant plant, long nextEpochSecond) throws IOException {
    data.nextEpochSecond = nextEpochSecond;
    for (Machine machine : plant.machines().values()) {
      data.counters.put(machine.id(), machine.bottleCount());
    }
    if (path == null) {
      return;
    }
    Path parent = path.toAbsolutePath().getParent();
    Files.createDirectories(parent);
    Path tmp = parent.resolve(path.getFileName() + ".tmp");
    JSON.writeValue(tmp.toFile(), data);
    try {
      Files.move(tmp, path, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
    } catch (AtomicMoveNotSupportedException e) {
      Files.move(tmp, path, StandardCopyOption.REPLACE_EXISTING);
    }
  }
}
