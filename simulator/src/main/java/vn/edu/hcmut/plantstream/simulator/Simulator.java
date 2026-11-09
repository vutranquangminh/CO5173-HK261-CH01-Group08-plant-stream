package vn.edu.hcmut.plantstream.simulator;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.atomic.AtomicBoolean;
import vn.edu.hcmut.plantstream.simulator.generators.Generators;

/**
 * Plant simulator: one clock drives the plant and every topic generator, one tick per simulated second.
 *
 * <p>Usage: {@code java -jar simulator/target/plant-stream-simulator.jar [--scenario simulator/scenarios/x.yaml]
 * [--bootstrap 127.0.0.1:9092] [--seconds N] [--lines N] [--seed N] [--generators a,b] [--fast] [--start ISO]
 * [--out-dir DIR [--limit N]] [--state PATH|none] [--manifest PATH] [--profile DIR|none]}
 *
 * <ul>
 *   <li>Running signals replay the seed profile ({@code data/seed/profile/}, from {@code make seed}) when it
 *       exists, else they are drawn around constant means; {@code --profile none} forces the latter.
 *   <li>Real time (default): each tick waits for its wall-clock second, so {@code ts} is the send time and the
 *       end-to-end latency {@code write_ts - ts} is meaningful.
 *   <li>{@code --fast}: no waiting; the clock starts at {@code --start} (or where the last run stopped). For
 *       fixtures and throughput runs.
 *   <li>{@code --out-dir}: write {@code <topic>.jsonl} and {@code manifest.json} instead of publishing to Kafka.
 * </ul>
 */
public final class Simulator {
  static final String DEFAULT_STATE = "data/simulator/state.json";

  private final Scenario scenario;
  private final Plant plant;
  private final Map<String, Generator> generators;
  private final Random random;
  private final ZoneId zone;
  private long ticks;

  public Simulator(Scenario scenario, ZoneId zone) {
    this(scenario, zone, Generators.create(scenario.generators, scenario.seed));
  }

  /** With an explicit set of generators instead of the registry (contract samples, tests). */
  public Simulator(Scenario scenario, ZoneId zone, Map<String, Generator> generators) {
    this(scenario, zone, generators, null);
  }

  /** With the seed {@code profile} (may be null) as the running signals of the machines. */
  public Simulator(Scenario scenario, ZoneId zone, Map<String, Generator> generators, SignalProfile profile) {
    this.scenario = scenario;
    this.zone = zone;
    plant = new Plant(scenario.plant, profile);
    scenario.validate(plant);
    random = new Random(scenario.seed);
    this.generators = generators;
  }

  public Plant plant() {
    return plant;
  }

  public List<String> generatorNames() {
    return List.copyOf(generators.keySet());
  }

  /** Ticks completed by the last {@link #run}. */
  public long ticks() {
    return ticks;
  }

  /**
   * Runs {@code scenario.seconds} ticks from {@code start} (0 = until {@code stop} is set) and returns what was
   * published. Real-time runs flush and save the state after every second, fast runs every 1000 seconds.
   */
  public Manifest run(Sink sink, SimState state, OffsetDateTime start, boolean fast, AtomicBoolean stop)
      throws IOException, InterruptedException {
    Manifest manifest = new Manifest();
    Emitter emitter = new Emitter(sink, state, manifest, zone);
    state.restoreCounters(plant);
    state.restorePlugins(generators);
    long started = System.currentTimeMillis();
    for (ticks = 0; !stop.get() && (scenario.seconds == 0 || ticks < scenario.seconds); ticks++) {
      OffsetDateTime ts = start.plusSeconds(ticks);
      // A MES close at a minute boundary must not overtake QC/sensor events from the preceding minute,
      // even in fast mode where the normal flush interval is 1000 ticks.
      if (fast && ticks > 0 && ticks % 60 == 0) {
        sink.flush();
      }
      if (!fast) {
        long wait = ts.toInstant().toEpochMilli() - System.currentTimeMillis();
        if (wait > 0) {
          Thread.sleep(wait);
        }
      }
      List<Scenario.Event> active = scenario.activeAt(ticks);
      plant.step(ticks, ts.toLocalTime().toSecondOfDay(), active, random);
      Tick tick = new Tick(ticks, ts, plant, params(active), scenario.name);
      emitter.begin(tick);
      for (Generator generator : generators.values()) {
        generator.tick(tick, emitter);
      }
      if (!fast || (ticks + 1) % 1000 == 0) {
        sink.flush();
        state.checkpointPlugins(generators);
        state.save(plant, ts.toEpochSecond() + 1);
      }
      long done = ticks + 1;
      if (done % (fast ? 10_000 : 10) == 0) {
        long seconds = Math.max(1, (System.currentTimeMillis() - started) / 1000);
        System.out.printf("%ds simulated: %s records (%d records/s)%n", done, manifest.counts(),
            manifest.counts().values().stream().mapToLong(Long::longValue).sum() / seconds);
      }
    }
    sink.flush();
    state.checkpointPlugins(generators);
    state.save(plant, start.plusSeconds(ticks).toEpochSecond());
    return manifest;
  }

  private static Map<String, Double> params(List<Scenario.Event> active) {
    Map<String, Double> params = new HashMap<>();
    for (Scenario.Event event : active) {
      if (Scenario.Event.PARAM.equals(event.type)) {
        params.put(event.key, event.value);
      }
    }
    return params;
  }

  public static void main(String[] args) throws Exception {
    Map<String, String> opts = parse(args);
    Scenario scenario = opts.containsKey("--scenario")
        ? Scenario.load(Path.of(opts.get("--scenario")))
        : new Scenario();
    if (opts.containsKey("--seconds")) {
      scenario.seconds = Long.parseLong(opts.get("--seconds"));
    }
    if (opts.containsKey("--lines")) {
      scenario.plant.lines = Integer.parseInt(opts.get("--lines"));
    }
    if (opts.containsKey("--seed")) {
      scenario.seed = Long.parseLong(opts.get("--seed"));
    }
    if (opts.containsKey("--generators")) {
      scenario.generators = Arrays.asList(opts.get("--generators").split(","));
    }
    ZoneId zone = ZoneId.of(System.getenv().getOrDefault("PLANT_TZ", "Asia/Ho_Chi_Minh"));
    boolean fast = opts.containsKey("--fast");
    String outDir = opts.get("--out-dir");
    // Files are reproducible fixtures: they start fresh unless a state file is asked for explicitly.
    SimState state = SimState.load(opts.getOrDefault("--state", outDir != null ? "none" : DEFAULT_STATE));
    SignalProfile profile = profile(opts.getOrDefault("--profile", SignalProfile.DEFAULT_DIR),
        opts.containsKey("--profile"));
    Simulator simulator = new Simulator(scenario, zone,
        Generators.create(scenario.generators, scenario.seed), profile);
    OffsetDateTime start = startTime(opts.get("--start"), fast, state, zone);

    // Ctrl+C stops the loop; the main thread then flushes, saves the state and writes the manifest.
    AtomicBoolean stop = new AtomicBoolean();
    Thread mainThread = Thread.currentThread();
    Runtime.getRuntime().addShutdownHook(new Thread(() -> {
      stop.set(true);
      try {
        mainThread.join(10_000);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }));

    Sink sink = outDir != null
        ? new JsonlSink(Path.of(outDir), Long.parseLong(opts.getOrDefault("--limit", "0")))
        : new KafkaSink(opts.getOrDefault("--bootstrap", "127.0.0.1:9092"));
    System.out.printf("signals: %s%n", profile == null ? "constant means (no seed profile)" : profile);
    System.out.printf("scenario %s, %d lines, %s from %s%n", scenario.name, scenario.plant.lines,
        fast ? "fast" : "real time", Emitter.TS.format(start));
    Manifest manifest;
    Map<String, String> files;
    try (sink) {
      manifest = simulator.run(sink, state, start, fast, stop);
      files = sink.files();
    }

    Map<String, Object> run = new LinkedHashMap<>();
    run.put("scenario", scenario.name);
    run.put("seed", scenario.seed);
    run.put("lines", scenario.plant.lines);
    run.put("mode", fast ? "fast" : "realtime");
    run.put("signals", profile == null ? "constant" : profile.source().toString());
    run.put("generators", simulator.generatorNames());
    run.put("plant_tz", zone.getId());
    run.put("start_ts", Emitter.TS.format(start));
    run.put("end_ts", Emitter.TS.format(start.plusSeconds(simulator.ticks())));
    run.put("ticks", simulator.ticks());
    String manifestPath = opts.getOrDefault("--manifest", outDir != null
        ? outDir + "/manifest.json"
        : "data/simulator/manifest-" + start.toEpochSecond() + ".json");
    manifest.write(Path.of(manifestPath), run, files);
    System.out.printf("done: %d s, records %s, manifest %s%n", simulator.ticks(), manifest.counts(), manifestPath);
  }

  /** The seed profile in {@code dir}; when not asked for explicitly, a missing directory means constant means. */
  static SignalProfile profile(String dir, boolean explicit) throws IOException {
    if (dir.equals("none")) {
      return null;
    }
    if (!Files.isDirectory(Path.of(dir))) {
      if (explicit) {
        throw new IOException("--profile " + dir + ": no such directory; run make seed first");
      }
      return null;
    }
    return SignalProfile.load(Path.of(dir));
  }

  /** Fast runs start at --start or where the previous run stopped; real-time runs at the next wall-clock second. */
  static OffsetDateTime startTime(String start, boolean fast, SimState state, ZoneId zone) {
    if (start != null) {
      return OffsetDateTime.parse(start).atZoneSameInstant(zone).toOffsetDateTime();
    }
    long now = Instant.now().getEpochSecond() + 1;
    long epochSecond = fast && state.nextEpochSecond() > 0 ? state.nextEpochSecond()
        : Math.max(now, state.nextEpochSecond());
    return Instant.ofEpochSecond(epochSecond).atZone(zone).toOffsetDateTime();
  }

  /** {@code --name value} pairs; {@code --fast} takes no value. */
  static Map<String, String> parse(String[] args) {
    Map<String, String> opts = new HashMap<>();
    for (int i = 0; i < args.length; i++) {
      if (!args[i].startsWith("--")) {
        throw new IllegalArgumentException("expected --option, got " + args[i]);
      }
      if (args[i].equals("--fast")) {
        opts.put(args[i], "true");
      } else if (i + 1 < args.length) {
        opts.put(args[i], args[++i]);
      } else {
        throw new IllegalArgumentException("missing value for " + args[i]);
      }
    }
    return opts;
  }
}
