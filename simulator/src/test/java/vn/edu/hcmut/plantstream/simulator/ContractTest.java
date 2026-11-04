package vn.edu.hcmut.plantstream.simulator;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.networknt.schema.JsonSchema;
import com.networknt.schema.JsonSchemaFactory;
import com.networknt.schema.SpecVersion;
import com.networknt.schema.ValidationMessage;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.ZoneId;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Records of every topic, committed samples and live generator output, must match {@code contracts/schemas/}. */
class ContractTest {
  /** Maven runs the tests in the module directory. */
  private static final Path CONTRACTS = Path.of("..", "contracts");
  /** Kafka key field of each topic; {@code seq_no} is continuous per key. */
  private static final Map<String, String> KEYS = Map.of(
      "sensor-readings", "machine_id",
      "qc-results", "line",
      "mes-batches", "batch_id",
      "erp-inventory", "material",
      "production-plan", "line");
  private static final ObjectMapper JSON = new ObjectMapper();

  private static JsonSchema schema(String topic) throws IOException {
    try (InputStream in = Files.newInputStream(CONTRACTS.resolve("schemas/" + topic + ".schema.json"))) {
      return JsonSchemaFactory.getInstance(SpecVersion.VersionFlag.V202012).getSchema(in);
    }
  }

  /** Every line validates, and {@code seq_no} goes 1, 2, 3, ... per key. Returns the record count. */
  private static int assertValid(Path file, String topic) throws IOException {
    JsonSchema schema = schema(topic);
    Map<String, Long> lastSeq = new HashMap<>();
    List<String> lines = Files.readAllLines(file, StandardCharsets.UTF_8);
    for (String line : lines) {
      JsonNode record = JSON.readTree(line);
      Set<ValidationMessage> errors = schema.validate(record);
      assertTrue(errors.isEmpty(), topic + ": " + errors + " in " + line);
      String key = record.get(KEYS.get(topic)).asText();
      long seq = record.get("seq_no").asLong();
      assertEquals(lastSeq.getOrDefault(key, 0L) + 1, seq, topic + " seq_no of key " + key);
      lastSeq.put(key, seq);
    }
    return lines.size();
  }

  private static Set<String> topicsIn(Path dir, String suffix) throws IOException {
    try (Stream<Path> files = Files.list(dir)) {
      Set<String> topics = new TreeSet<>();
      files.map(f -> f.getFileName().toString()).filter(n -> n.endsWith(suffix))
          .forEach(n -> topics.add(n.substring(0, n.length() - suffix.length())));
      return topics;
    }
  }

  @Test
  void everyTopicHasASchemaAndASample() throws IOException {
    assertEquals(KEYS.keySet(), topicsIn(CONTRACTS.resolve("schemas"), ".schema.json"));
    assertEquals(KEYS.keySet(), topicsIn(CONTRACTS.resolve("samples"), ".jsonl"));
  }

  @Test
  void committedSamplesMatchTheSchemas() throws IOException {
    for (String topic : KEYS.keySet()) {
      int records = assertValid(CONTRACTS.resolve("samples/" + topic + ".jsonl"), topic);
      assertTrue(records > 0 && records <= ContractSamples.LIMIT, topic + ": " + records);
    }
  }

  @Test
  void contractSamplesGeneratorMatchesTheSchemas(@TempDir Path dir) throws Exception {
    ContractSamples.write(dir, 3600);
    for (String topic : KEYS.keySet()) {
      assertTrue(assertValid(dir.resolve(topic + ".jsonl"), topic) > 0, topic);
    }
  }

  /** Covers every generator registered in {@code Generators}, including the qc and supply ones once added. */
  @Test
  void registeredGeneratorsMatchTheSchemas(@TempDir Path dir) throws Exception {
    Scenario scenario = Scenario.load(Path.of("scenarios/demo.yaml"));
    scenario.seconds = 900;
    Simulator simulator = new Simulator(scenario, ZoneId.of("Asia/Ho_Chi_Minh"));
    try (JsonlSink sink = new JsonlSink(dir, 0)) {
      simulator.run(sink, SimState.load("none"), ContractSamples.START, true, new AtomicBoolean());
    }
    Set<String> produced = topicsIn(dir, ".jsonl");
    assertFalse(produced.isEmpty());
    for (String topic : produced) {
      assertTrue(KEYS.containsKey(topic), "topic without a contract: " + topic);
      assertValid(dir.resolve(topic + ".jsonl"), topic);
    }
  }

  @Test
  void schemaRejectsAnUnknownStateAndAnExtraField() throws IOException {
    String line = Files.readAllLines(CONTRACTS.resolve("samples/sensor-readings.jsonl")).get(0);
    ObjectNode idle = (ObjectNode) JSON.readTree(line);
    idle.put("state", "IDLE");
    assertFalse(schema("sensor-readings").validate(idle).isEmpty());
    ObjectNode extra = (ObjectNode) JSON.readTree(line);
    extra.put("speed", 10);
    assertFalse(schema("sensor-readings").validate(extra).isEmpty());
  }
}
