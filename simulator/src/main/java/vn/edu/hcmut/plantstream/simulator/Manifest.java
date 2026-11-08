package vn.edu.hcmut.plantstream.simulator;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import com.fasterxml.jackson.databind.SerializationFeature;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.TreeMap;

/**
 * What one run published: record count and {@code seq_no} range per (topic, key), plus the run parameters.
 *
 * <p>This is the "expected" side of the correctness check (#7): every key must arrive with every sequence
 * number from {@code first_seq} to {@code last_seq} exactly once. The evaluation plan also asks for the git SHA,
 * the generator parameters and a SHA-256 of every input file.
 */
public final class Manifest {
  private static final ObjectMapper JSON = new ObjectMapper()
      .setPropertyNamingStrategy(PropertyNamingStrategies.SNAKE_CASE)
      .enable(SerializationFeature.INDENT_OUTPUT);

  /** Serialised per key as {@code count, first_seq, last_seq}; public fields for Jackson. */
  public static final class KeyStats {
    public long count;
    public long firstSeq;
    public long lastSeq;
  }

  private final Map<String, Map<String, KeyStats>> topics = new TreeMap<>();

  void record(String topic, String key, long seq) {
    KeyStats stats = topics.computeIfAbsent(topic, t -> new TreeMap<>()).computeIfAbsent(key, k -> new KeyStats());
    if (stats.count == 0) {
      stats.firstSeq = seq;
    }
    stats.count++;
    stats.lastSeq = seq;
  }

  /** Records per topic. */
  public Map<String, Long> counts() {
    Map<String, Long> counts = new TreeMap<>();
    topics.forEach((topic, keys) -> counts.put(topic,
        keys.values().stream().mapToLong(stats -> stats.count).sum()));
    return counts;
  }

  public Map<String, Map<String, KeyStats>> topics() {
    return topics;
  }

  void write(Path path, Map<String, Object> run, Map<String, String> files) throws IOException {
    Map<String, Object> out = new LinkedHashMap<>(run);
    out.put("git_sha", gitSha(Path.of(".")));
    out.put("records", counts());
    out.put("topics", topics);
    out.put("files_sha256", files);
    Path parent = path.toAbsolutePath().getParent();
    Files.createDirectories(parent);
    JSON.writeValue(path.toFile(), out);
  }

  /** {@code GIT_SHA} if set, else HEAD read from {@code .git} (the repo is mounted in the container), else "". */
  static String gitSha(Path root) {
    String env = System.getenv("GIT_SHA");
    if (env != null && !env.isBlank()) {
      return env.trim();
    }
    try {
      Path git = root.resolve(".git");
      String head = Files.readString(git.resolve("HEAD"), StandardCharsets.UTF_8).trim();
      if (!head.startsWith("ref: ")) {
        return head;
      }
      String ref = head.substring(5);
      Path loose = git.resolve(ref);
      if (Files.exists(loose)) {
        return Files.readString(loose, StandardCharsets.UTF_8).trim();
      }
      for (String line : Files.readAllLines(git.resolve("packed-refs"), StandardCharsets.UTF_8)) {
        if (line.endsWith(" " + ref)) {
          return line.substring(0, line.indexOf(' '));
        }
      }
    } catch (IOException e) {
      // not a checkout: leave it empty
    }
    return "";
  }
}
