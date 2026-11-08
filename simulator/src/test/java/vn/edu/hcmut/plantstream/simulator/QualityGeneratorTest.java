package vn.edu.hcmut.plantstream.simulator;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class QualityGeneratorTest {
  private static final ObjectMapper JSON = new ObjectMapper();
  private static final OffsetDateTime START = OffsetDateTime.parse("2026-11-02T08:00:00+07:00");

  private static List<JsonNode> records(Path file) throws Exception {
    return Files.readAllLines(file).stream().map(line -> {
      try {
        return JSON.readTree(line);
      } catch (Exception ex) {
        throw new IllegalArgumentException(ex);
      }
    }).toList();
  }

  private static void run(Scenario scenario, Path dir) throws Exception {
    Simulator sim = new Simulator(scenario, ZoneId.of("Asia/Ho_Chi_Minh"));
    try (JsonlSink sink = new JsonlSink(dir, 0)) {
      sim.run(sink, SimState.load("none"), START, true, new AtomicBoolean());
    }
  }

  @Test
  void qualityFollowsLineFlowAndCompletesBatches(@TempDir Path dir) throws Exception {
    Scenario scenario = new Scenario();
    scenario.seconds = 125;
    scenario.plant.randomStops = false;
    run(scenario, dir);
    List<JsonNode> sensors = records(dir.resolve("sensor-readings.jsonl"));
    List<JsonNode> qc = records(dir.resolve("qc-results.jsonl"));
    List<JsonNode> mes = records(dir.resolve("mes-batches.jsonl"));

    Map<String, Long> produced = new HashMap<>();
    for (JsonNode row : sensors) {
      if (row.get("machine_id").asText().endsWith("-LABELER")) {
        produced.put(row.get("line").asText(), row.get("bottle_count").asLong());
      }
    }
    for (String line : List.of("L1", "L2", "L3")) {
      long inspections = qc.stream().filter(row -> line.equals(row.get("line").asText())).count();
      assertEquals(produced.get(line), inspections, line + " inspections equal LABELER output");
      assertEquals(inspections, qc.stream().filter(row -> line.equals(row.get("line").asText()))
          .map(row -> row.get("bottle_id").asText()).distinct().count());
    }
    assertEquals(15, mes.size()); // 3 lines x (open at 0, close/open at 60, close/open at 120)
    for (JsonNode row : mes) {
      assertEquals(3, row.get("lots").size());
      assertNotNull(row.get("batch_id"));
      assertEquals(OffsetDateTime.parse(row.get("ts").asText()).toInstant(),
          OffsetDateTime.parse(row.get("end_ts").isNull() ? row.get("start_ts").asText()
              : row.get("end_ts").asText()).toInstant());
    }
    for (JsonNode row : qc) {
      assertTrue(mes.stream().anyMatch(batch -> batch.get("batch_id").asText()
          .equals(row.get("batch_id").asText())));
    }
  }

  @Test
  void scenarioParameterRaisesDefectsAndStopsProduceNoQc(@TempDir Path dir) throws Exception {
    Scenario scenario = Scenario.load(Path.of("scenarios/demo.yaml"));
    scenario.seconds = 470;
    scenario.plant.randomStops = false;
    run(scenario, dir);
    List<JsonNode> qc = records(dir.resolve("qc-results.jsonl"));
    List<JsonNode> sensor = records(dir.resolve("sensor-readings.jsonl"));
    long baseline = qc.stream().filter(row -> "L2".equals(row.get("line").asText())
        && START.plusSeconds(120).isAfter(OffsetDateTime.parse(row.get("ts").asText()))
        && !"OK".equals(row.get("result").asText())).count();
    long spike = qc.stream().filter(row -> "L2".equals(row.get("line").asText())
        && !START.plusSeconds(420).isAfter(OffsetDateTime.parse(row.get("ts").asText()))
        && !"OK".equals(row.get("result").asText())).count();
    assertTrue(spike > baseline / 2, "50 s of scenario defects exceed half of 120 s baseline");
    long l1AtStop = qc.stream().filter(row -> "L1".equals(row.get("line").asText())
        && !START.plusSeconds(120).isAfter(OffsetDateTime.parse(row.get("ts").asText()))
        && START.plusSeconds(165).isAfter(OffsetDateTime.parse(row.get("ts").asText()))).count();
    assertEquals(0, l1AtStop);
    assertTrue(sensor.stream().anyMatch(row -> "L1-FILLER".equals(row.get("machine_id").asText())
        && "STOP".equals(row.get("state").asText())));
  }
}