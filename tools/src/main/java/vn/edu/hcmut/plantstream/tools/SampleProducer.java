package vn.edu.hcmut.plantstream.tools;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Random;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

/**
 * Publishes fake sensor-readings for 12 machines, one record per machine per second.
 *
 * <p>Only for testing the Spark framework until the simulator (#3) is ready; not a replacement for it.
 *
 * <p>Usage: {@code java -jar tools/target/plant-stream-tools.jar [--bootstrap 127.0.0.1:9092] [--seconds 0]
 * [--stop-prob 0.002] [--degrade L1-CAPPER] [--degrade-rate 0.002]}
 *
 * <p>{@code --degrade} makes one machine's vibration, temp and current drift upward by {@code --degrade-rate}
 * (relative) per second, to exercise the health score of BR3.
 */
public final class SampleProducer {
  private static final String TOPIC = "sensor-readings";
  private static final String[] LINES = {"L1", "L2", "L3"};
  private static final String[] MACHINES = {"MIXER", "FILLER", "CAPPER", "LABELER"};
  private static final int RATED_BOTTLES_PER_SEC = 4;
  private static final DateTimeFormatter TS = DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSSXXX");

  private static final class Machine {
    final String id;
    final String line;
    long seq;
    long count;
    boolean running = true;
    int stopLeft;

    Machine(String id, String line) {
      this.id = id;
      this.line = line;
    }
  }

  private SampleProducer() {}

  public static void main(String[] args) throws Exception {
    Map<String, String> opts = parse(args);
    String bootstrap = opts.getOrDefault("--bootstrap", "127.0.0.1:9092");
    long seconds = Long.parseLong(opts.getOrDefault("--seconds", "0")); // 0 = run until Ctrl+C
    double stopProb = Double.parseDouble(opts.getOrDefault("--stop-prob", "0.002")); // RUN -> STOP per second
    String degrade = opts.get("--degrade");
    double degradeRate = Double.parseDouble(opts.getOrDefault("--degrade-rate", "0.002"));

    Properties props = new Properties();
    props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
    props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
    props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
    props.put(ProducerConfig.ACKS_CONFIG, "all");

    List<Machine> machines = new ArrayList<>();
    for (String line : LINES) {
      for (String machine : MACHINES) {
        machines.add(new Machine(line + "-" + machine, line));
      }
    }

    // Ctrl+C stops the loop; the main thread then flushes and closes the producer.
    AtomicBoolean stop = new AtomicBoolean();
    Thread mainThread = Thread.currentThread();
    Runtime.getRuntime().addShutdownHook(new Thread(() -> {
      stop.set(true);
      try {
        mainThread.join(5000);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }));

    ObjectMapper json = new ObjectMapper();
    Random random = new Random();
    long started = System.currentTimeMillis();
    try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
      for (long tick = 0; !stop.get() && (seconds == 0 || tick < seconds); ) {
        String ts = OffsetDateTime.now(ZoneOffset.UTC).format(TS);
        for (Machine m : machines) {
          if (m.running && random.nextDouble() < stopProb) {
            m.running = false;
            m.stopLeft = 15 + random.nextInt(76);
          } else if (!m.running && --m.stopLeft <= 0) {
            m.running = true;
          }
          if (m.running) {
            m.count += RATED_BOTTLES_PER_SEC - random.nextInt(2);
          }
          m.seq++;
          double drift = m.id.equals(degrade) ? degradeRate * tick : 0.0;
          Map<String, Object> value = new LinkedHashMap<>();
          value.put("ts", ts);
          value.put("line", m.line);
          value.put("machine_id", m.id);
          value.put("seq_no", m.seq);
          value.put("state", m.running ? "RUN" : "STOP");
          value.put("bottle_count", m.count);
          value.put("vibration", gauss(random, m.running ? 0.45 * (1 + drift) : 0.05, 0.03, 4));
          value.put("temp", gauss(random, m.running ? 55 + 10 * drift : 35, 1.5, 2));
          value.put("pressure", gauss(random, m.running ? 3.2 : 0.0, 0.1, 3));
          value.put("current", gauss(random, m.running ? 12 * (1 + drift / 2) : 0.5, 0.6, 2));
          producer.send(new ProducerRecord<>(TOPIC, m.id, json.writeValueAsString(value)));
        }
        tick++;
        if (tick % 10 == 0) {
          System.out.printf("%ds: sent %d records%n", tick, tick * machines.size());
        }
        long sleep = started + tick * 1000 - System.currentTimeMillis();
        if (sleep > 0) {
          Thread.sleep(sleep);
        }
      }
      producer.flush();
    }
  }

  private static double gauss(Random random, double mean, double sd, int decimals) {
    double scale = Math.pow(10, decimals);
    return Math.round((mean + sd * random.nextGaussian()) * scale) / scale;
  }

  private static Map<String, String> parse(String[] args) {
    Map<String, String> opts = new HashMap<>();
    for (int i = 0; i + 1 < args.length; i += 2) {
      if (!args[i].startsWith("--")) {
        throw new IllegalArgumentException("expected --option value, got " + args[i]);
      }
      opts.put(args[i], args[i + 1]);
    }
    return opts;
  }
}
