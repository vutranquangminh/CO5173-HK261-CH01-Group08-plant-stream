package vn.edu.hcmut.plantstream.tools;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Runs Solution B jobs sequentially every ten minutes, appending cycle evidence without overwriting it. */
public final class BatchBScheduler {
  private static final ObjectMapper JSON = new ObjectMapper();
  private static final Set<String> JOBS = Set.of("br1_oee", "br5_defects", "br6_batch_trace");
  private static final String IDENTIFIER = "[a-z][a-z0-9_]*";

  private BatchBScheduler() {}

  public record Spec(String job, List<String> tables) {
    public Spec {
      if (!JOBS.contains(job) || tables.isEmpty() || tables.stream().anyMatch(t -> !t.matches(IDENTIFIER))) {
        throw new IllegalArgumentException("expected registered Java BR job:table[,table...] (simple identifiers)");
      }
    }
  }

  public static Spec parseSpec(String value) {
    String[] parts = value.split(":", -1);
    if (parts.length != 2) {
      throw new IllegalArgumentException("expected job:table[,table...]");
    }
    return new Spec(parts[0], Arrays.asList(parts[1].split(",", -1)));
  }

  public static long parseCount(String output) {
    String normalized = output.trim();
    if (!normalized.matches("(?s)count\\s*-+\\s*[0-9]+\\s*\\(1 rows?\\)")) {
      throw new IllegalArgumentException("unexpected cqlsh COUNT output: " + output);
    }
    return Long.parseLong(normalized.replaceFirst("(?s)^count\\s*-+\\s*([0-9]+)\\s*\\(1 rows?\\)$", "$1"));
  }

  private record Result(int returncode, String stdout, String stderr) {}

  private static Result command(Path root, List<String> argv) throws IOException, InterruptedException {
    Path stdout = Files.createTempFile("batch-b-out", ".txt");
    Path stderr = Files.createTempFile("batch-b-err", ".txt");
    try {
      Process process = new ProcessBuilder(argv).directory(root.toFile())
          .redirectOutput(stdout.toFile()).redirectError(stderr.toFile()).start();
      int code = process.waitFor();
      return new Result(code, Files.readString(stdout), Files.readString(stderr));
    } finally {
      Files.deleteIfExists(stdout);
      Files.deleteIfExists(stderr);
    }
  }

  private static List<String> compose(Path root, String... args) {
    List<String> argv = new ArrayList<>(List.of("docker", "compose", "-f",
        root.resolve("docker-compose.dev.yml").toString()));
    argv.addAll(List.of(args));
    return argv;
  }

  public static Map<String, Object> cycle(Path root, int number, List<Spec> jobs, int interval)
      throws InterruptedException {
    Map<String, Object> entry = new LinkedHashMap<>();
    entry.put("cycle", number);
    entry.put("scheduled_interval_s", interval);
    entry.put("started_utc", Instant.now().toString());
    List<Map<String, Object>> details = new ArrayList<>();
    entry.put("jobs", details);
    boolean success = true;
    for (Spec spec : jobs) {
      List<String> argv = compose(root, "run", "--rm", "-e", "RUN_MODE=batch", "-e",
          "KEYSPACE=plant_b", "spark", spec.job());
      Map<String, Object> item = new LinkedHashMap<>();
      item.put("job", spec.job());
      item.put("tables", spec.tables());
      item.put("started_utc", Instant.now().toString());
      item.put("command", argv);
      item.put("keyspace", "plant_b");
      item.put("run_mode", "batch");
      try {
        Result result = command(root, argv);
        item.put("returncode", result.returncode());
        item.put("stdout", result.stdout());
        item.put("stderr", result.stderr());
        if (result.returncode() != 0) {
          success = false;
          item.put("row_counts", null);
        } else {
          Map<String, Long> counts = new LinkedHashMap<>();
          for (String table : spec.tables()) {
            Result count = command(root, compose(root, "exec", "-T", "cassandra", "cqlsh", "-e",
                "SELECT COUNT(*) FROM plant_b." + table + ";"));
            if (count.returncode() != 0) {
              throw new IOException("count " + table + " failed: " + count.stderr());
            }
            counts.put(table, parseCount(count.stdout()));
          }
          item.put("row_counts", counts);
          if (counts.values().stream().allMatch(value -> value == 0)) {
            item.put("count_error", "all configured tables have zero rows");
            success = false;
          }
        }
      } catch (IOException | IllegalArgumentException ex) {
        item.put("row_counts", null);
        item.put("count_error", ex.toString());
        success = false;
      }
      item.put("finished_utc", Instant.now().toString());
      details.add(item);
    }
    entry.put("success", success);
    entry.put("finished_utc", Instant.now().toString());
    return entry;
  }

  public static int schedule(Path root, List<Spec> jobs, int interval, int maxRuns, Path output)
      throws IOException, InterruptedException {
    Path parent = output.toAbsolutePath().getParent();
    Files.createDirectories(parent);
    long begun = System.nanoTime();
    int slot = 0;
    int failures = 0;
    for (int completed = 0; maxRuns == 0 || completed < maxRuns; completed++) {
      long wait = begun + slot * interval * 1_000_000_000L - System.nanoTime();
      if (wait > 0) {
        java.util.concurrent.TimeUnit.NANOSECONDS.sleep(wait);
      }
      Map<String, Object> entry = cycle(root, completed + 1, jobs, interval);
      entry.put("slot", slot);
      Files.writeString(output, JSON.writeValueAsString(entry) + "\n", StandardCharsets.UTF_8,
          StandardOpenOption.CREATE, StandardOpenOption.APPEND);
      if (!Boolean.TRUE.equals(entry.get("success"))) {
        failures++;
      }
      slot++;
      while (begun + slot * interval * 1_000_000_000L < System.nanoTime()) {
        slot++;
      }
    }
    return failures;
  }

  public static void main(String[] args) throws Exception {
    List<Spec> jobs = new ArrayList<>();
    int interval = 600;
    int maxRuns = 0;
    Path output = Path.of("data/batch_b_runs.jsonl");
    for (int i = 0; i < args.length; i++) {
      switch (args[i]) {
        case "--job" -> jobs.add(parseSpec(args[++i]));
        case "--interval" -> interval = Integer.parseInt(args[++i]);
        case "--max-runs" -> maxRuns = Integer.parseInt(args[++i]);
        case "--output" -> output = Path.of(args[++i]);
        default -> throw new IllegalArgumentException("unknown option: " + args[i]);
      }
    }
    if (jobs.isEmpty() || interval <= 0 || maxRuns < 0 ||
        jobs.stream().map(Spec::job).distinct().count() != jobs.size()) {
      throw new IllegalArgumentException("provide unique --job entries, positive --interval and --max-runs");
    }
    Path root = Path.of("").toAbsolutePath();
    if (!Files.isRegularFile(root.resolve("docker-compose.dev.yml"))) {
      throw new IllegalStateException("run from repository root");
    }
    int failures = schedule(root, jobs, interval, maxRuns, output);
    if (failures != 0) {
      throw new IllegalStateException(failures + " cycle(s) failed; see " + output);
    }
  }
}