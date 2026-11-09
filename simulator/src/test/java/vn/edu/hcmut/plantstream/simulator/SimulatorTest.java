package vn.edu.hcmut.plantstream.simulator;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class SimulatorTest {
  private static final ZoneId ZONE = ZoneId.of("Asia/Ho_Chi_Minh");
  private static final OffsetDateTime START = OffsetDateTime.parse("2026-11-02T08:00:00+07:00");
  private static final ObjectMapper JSON = new ObjectMapper();

  private static Manifest runFast(Scenario scenario, Path dir, SimState state, OffsetDateTime start)
      throws Exception {
    Simulator simulator = new Simulator(scenario, ZONE);
    try (JsonlSink sink = new JsonlSink(dir, 0)) {
      return simulator.run(sink, state, start, true, new AtomicBoolean());
    }
  }

  private static List<JsonNode> read(Path file) throws IOException {
    List<JsonNode> records = new ArrayList<>();
    for (String line : Files.readAllLines(file, StandardCharsets.UTF_8)) {
      records.add(JSON.readTree(line));
    }
    return records;
  }

  @Test
  void productionScenarioPublishesOneRecordPerMachinePerSecond(@TempDir Path dir) throws Exception {
    Scenario scenario = Scenario.load(Path.of("scenarios/production.yaml"));
    scenario.generators = List.of("sensor");
    scenario.seconds = 120;
    scenario.generators = List.of("sensor");
    Manifest manifest = runFast(scenario, dir, SimState.load("none"), START);

    List<JsonNode> records = read(dir.resolve("sensor-readings.jsonl"));
    assertEquals(120 * 12, records.size());
    assertEquals(Map.of("sensor-readings", 1440L), manifest.counts());

    Map<String, Long> lastSeq = new HashMap<>();
    int fillerStops = 0;
    for (JsonNode record : records) {
      String machine = record.get("machine_id").asText();
      long seq = record.get("seq_no").asLong();
      assertEquals(lastSeq.getOrDefault(machine, 0L) + 1, seq, "seq_no continuous for " + machine);
      lastSeq.put(machine, seq);
      OffsetDateTime ts = OffsetDateTime.parse(record.get("ts").asText());
      assertEquals(START.plusSeconds(seq - 1).toInstant(), ts.toInstant());
      assertTrue(record.get("ts").asText().endsWith(".000+07:00"));
      assertEquals(machine.substring(0, 2), record.get("line").asText());
      if (machine.equals("L1-FILLER") && record.get("state").asText().equals(Machine.STOP)) {
        fillerStops++;
      }
    }
    assertEquals(45, fillerStops, "L1-FILLER stopped from 60 s to 104 s");
    Manifest.KeyStats filler = manifest.topics().get("sensor-readings").get("L1-FILLER");
    assertEquals(1, filler.firstSeq);
    assertEquals(120, filler.lastSeq);
  }

  @Test
  void sameSeedGivesTheSameRecords(@TempDir Path dir) throws Exception {
    Scenario scenario = Scenario.load(Path.of("scenarios/demo.yaml"));
    scenario.seconds = 300;
    runFast(scenario, dir.resolve("a"), SimState.load("none"), START);
    runFast(Scenario.load(Path.of("scenarios/demo.yaml")), dir.resolve("b"), SimState.load("none"), START);
    // b ran the full 900 s; compare the first 300 s of records
    List<String> a = Files.readAllLines(dir.resolve("a/sensor-readings.jsonl"));
    List<String> b = Files.readAllLines(dir.resolve("b/sensor-readings.jsonl")).subList(0, a.size());
    assertEquals(a, b);
  }

  @Test
  void restartContinuesSeqNumbersCountersAndClock(@TempDir Path dir) throws Exception {
    String stateFile = dir.resolve("state.json").toString();
    Scenario scenario = new Scenario();
    scenario.plant.randomStops = false;
    scenario.seconds = 30;
    runFast(scenario, dir.resolve("first"), SimState.load(stateFile), START);
    SimState resumed = SimState.load(stateFile);
    OffsetDateTime next = Simulator.startTime(null, true, resumed, ZONE);
    assertEquals(START.plusSeconds(30).toInstant(), next.toInstant());
    Manifest second = runFast(scenario, dir.resolve("second"), resumed, next);

    assertEquals(31, second.topics().get("sensor-readings").get("L2-LABELER").firstSeq);
    // L3-LABELER is the last record of every second
    List<JsonNode> before = read(dir.resolve("first/sensor-readings.jsonl"));
    List<JsonNode> after = read(dir.resolve("second/sensor-readings.jsonl"));
    JsonNode lastBefore = before.get(before.size() - 1);
    JsonNode firstAfter = after.get(11);
    assertEquals("L3-LABELER", lastBefore.get("machine_id").asText());
    assertEquals("L3-LABELER", firstAfter.get("machine_id").asText());
    assertTrue(lastBefore.get("bottle_count").asLong() > 0);
    assertTrue(firstAfter.get("bottle_count").asLong() >= lastBefore.get("bottle_count").asLong(),
        "the cumulative counter continues after a restart");
  }

  @Test
  void generatorsCannotSetTsOrSeqNo(@TempDir Path dir) throws Exception {
    try (JsonlSink sink = new JsonlSink(dir, 0)) {
      Emitter emitter = new Emitter(sink, SimState.load("none"), new Manifest(), ZONE);
      assertThrows(IllegalArgumentException.class,
          () -> emitter.emit("sensor-readings", "L1-MIXER",
              Map.<String, Object>of("ts", "2026-11-02T08:00:00.000+07:00")));
    }
  }

  @Test
  void jsonlLimitKeepsTheFirstRecordsOfEachTopic(@TempDir Path dir) throws Exception {
    Scenario scenario = new Scenario();
    scenario.generators = List.of("sensor");
    scenario.seconds = 100;
    scenario.generators = List.of("sensor");
    Simulator simulator = new Simulator(scenario, ZONE);
    Manifest manifest;
    try (JsonlSink sink = new JsonlSink(dir, 1000)) {
      manifest = simulator.run(sink, SimState.load("none"), START, true, new AtomicBoolean());
    }
    assertEquals(1000, Files.readAllLines(dir.resolve("sensor-readings.jsonl")).size());
    assertEquals(Map.of("sensor-readings", 1000L), manifest.counts());
  }
}
