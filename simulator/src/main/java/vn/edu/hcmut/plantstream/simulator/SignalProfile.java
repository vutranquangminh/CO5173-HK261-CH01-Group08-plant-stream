package vn.edu.hcmut.plantstream.simulator;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;
import java.util.stream.Stream;
import java.util.zip.GZIPInputStream;

/**
 * Running signals per machine and second of the day, replayed from the seed ({@code data/seed/profile/}, written by
 * the Spark job {@code seed_prepare} from Azure PdM; {@code seed.parquet} holds the same values for the BR3
 * baseline).
 *
 * <p>Files: gzipped or plain CSV with the header {@code machine_id,second,vibration,temp,pressure,current}. Lines
 * beyond the seed (throughput runs) reuse the machine of the same type on line {@code ((n - 1) mod lines) + 1},
 * one hour later per round, so they do not move in lockstep.
 */
public final class SignalProfile {
  public static final String DEFAULT_DIR = "data/seed/profile";
  static final int DAY_SECONDS = 86_400;
  static final int SIGNALS = 4;

  private final Map<String, float[]> values;
  private final int lines;
  private final Path source;

  private SignalProfile(Map<String, float[]> values, int lines, Path source) {
    this.values = values;
    this.lines = lines;
    this.source = source;
  }

  public static SignalProfile load(Path dir) throws IOException {
    List<Path> files;
    try (Stream<Path> list = Files.list(dir)) {
      files = list.filter(p -> p.getFileName().toString().matches("part-.*\\.csv(\\.gz)?")).sorted().toList();
    }
    if (files.isEmpty()) {
      throw new IOException("no part-*.csv.gz in " + dir + "; run make seed first");
    }
    Map<String, float[]> values = new HashMap<>();
    Map<String, Integer> rows = new HashMap<>();
    for (Path file : files) {
      try (InputStream raw = Files.newInputStream(file);
          InputStream in = file.toString().endsWith(".gz") ? new GZIPInputStream(raw, 1 << 16) : raw;
          BufferedReader reader = new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8))) {
        String header = reader.readLine();
        if (header == null || !header.equals("machine_id,second,vibration,temp,pressure,current")) {
          throw new IOException(file + ": unexpected header " + header);
        }
        for (String line = reader.readLine(); line != null; line = reader.readLine()) {
          String[] f = line.split(",");
          float[] machine = values.computeIfAbsent(f[0], k -> new float[DAY_SECONDS * SIGNALS]);
          int second = Integer.parseInt(f[1]);
          for (int s = 0; s < SIGNALS; s++) {
            machine[second * SIGNALS + s] = Float.parseFloat(f[2 + s]);
          }
          rows.merge(f[0], 1, Integer::sum);
        }
      }
    }
    TreeSet<Integer> lineNumbers = new TreeSet<>();
    for (Map.Entry<String, Integer> machine : rows.entrySet()) {
      if (machine.getValue() != DAY_SECONDS) {
        throw new IOException(dir + ": " + machine.getKey() + " has " + machine.getValue() + " seconds, expected "
            + DAY_SECONDS);
      }
      lineNumbers.add(lineNumber(machine.getKey()));
    }
    return new SignalProfile(values, lineNumbers.last(), dir);
  }

  private static int lineNumber(String machineId) {
    return Integer.parseInt(machineId.substring(1, machineId.indexOf('-')));
  }

  public int machines() {
    return values.size();
  }

  public Path source() {
    return source;
  }

  /**
   * Vibration, temp, pressure and current of a running machine at {@code secondOfDay}, or null when the profile has
   * no machine of that type (the plant then draws the Gaussian signals).
   */
  public double[] at(String line, String type, int secondOfDay) {
    int n = Integer.parseInt(line.substring(1));
    float[] machine = values.get("L" + ((n - 1) % lines + 1) + "-" + type);
    if (machine == null) {
      return null;
    }
    int second = Math.floorMod(secondOfDay + (n - 1) / lines * 3600, DAY_SECONDS);
    double[] signals = new double[SIGNALS];
    for (int s = 0; s < SIGNALS; s++) {
      signals[s] = machine[second * SIGNALS + s];
    }
    return signals;
  }

  @Override
  public String toString() {
    List<String> ids = new ArrayList<>(new TreeSet<>(values.keySet()));
    return "seed profile " + source + " (" + ids.size() + " machines)";
  }
}
