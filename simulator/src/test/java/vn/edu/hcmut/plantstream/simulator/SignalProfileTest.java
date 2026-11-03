package vn.edu.hcmut.plantstream.simulator;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.io.OutputStream;
import java.io.PrintWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.zip.GZIPOutputStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import vn.edu.hcmut.plantstream.simulator.generators.SensorGenerator;

class SignalProfileTest {
  /** Vibration of the test profile: 0.400 + 0.001 x (second mod 100), the other signals constant. */
  private static double vibration(String machine, int second) {
    return machine.startsWith("L2") ? 0.5 : 0.4 + 0.001 * (second % 100);
  }

  /** A profile in the format seed_prepare writes, for {@code machines} and {@code seconds} seconds each. */
  private static Path profile(Path dir, List<String> machines, int seconds) throws IOException {
    Files.createDirectories(dir);
    Path file = dir.resolve("part-00000-test.csv.gz");
    try (OutputStream out = new GZIPOutputStream(Files.newOutputStream(file));
        PrintWriter writer = new PrintWriter(new java.io.OutputStreamWriter(out, StandardCharsets.UTF_8))) {
      writer.print("machine_id,second,vibration,temp,pressure,current\n");
      for (String machine : machines) {
        for (int s = 0; s < seconds; s++) {
          writer.printf("%s,%d,%.3f,56.5,3.15,12.4%n", machine, s, vibration(machine, s));
        }
      }
    }
    return dir;
  }

  @Test
  void loadsAndLooksUpPerSecondValues(@TempDir Path dir) throws IOException {
    SignalProfile profile = SignalProfile.load(profile(dir, List.of("L1-MIXER", "L2-MIXER"), 86_400));

    assertEquals(2, profile.machines());
    assertArrayEquals(new double[] {0.457, 56.5, 3.15, 12.4}, profile.at("L1", "MIXER", 57), 1e-6);
    assertEquals(0.5, profile.at("L2", "MIXER", 57)[0], 1e-6);
    assertNull(profile.at("L1", "FILLER", 57), "no FILLER in this profile: constant means");
    // L3 is beyond the 2 seed lines: L1 one hour later
    assertEquals(vibration("L1", 3600 + 42), profile.at("L3", "MIXER", 42)[0], 1e-6);
    assertEquals(vibration("L1", 10), profile.at("L1", "MIXER", 86_410)[0], 1e-6, "wraps around midnight");
  }

  @Test
  void rejectsAnIncompleteDay(@TempDir Path dir) throws IOException {
    assertThrows(IOException.class, () -> SignalProfile.load(profile(dir, List.of("L1-MIXER"), 3600)));
  }

  @Test
  void runningMachinesReplayTheProfileWithTheScenarioDrift(@TempDir Path dir) throws IOException {
    SignalProfile profile = SignalProfile.load(profile(dir, List.of("L1-MIXER"), 86_400));
    Scenario scenario = new Scenario();
    scenario.plant.randomStops = false;
    Scenario.Event degrade = new Scenario.Event();
    degrade.type = Scenario.Event.DEGRADE;
    degrade.machine = "L1-MIXER";
    degrade.rate = 0.01;
    scenario.events = List.of(degrade);
    Plant plant = new Plant(scenario.plant, profile);

    plant.step(50, 1000, scenario.activeAt(50), new Random(1));

    Machine mixer = plant.machine("L1-MIXER");
    // drift 0.01 x 50 = 0.5: vibration x 1.5, temp + 5, current x 1.25
    assertEquals(Math.round(vibration("L1", 1000) * 1.5 * 1e4) / 1e4, mixer.vibration(), 1e-9);
    assertEquals(61.5, mixer.temp(), 1e-9);
    assertEquals(3.15, mixer.pressure(), 1e-9);
    assertEquals(15.5, mixer.current(), 1e-9);
    assertEquals(0.45, plant.machine("L1-FILLER").vibration(), 0.15, "not in the profile: constant mean");
  }

  @Test
  void simulatorReplaysTheProfileAtThePlantTimeOfDay(@TempDir Path dir) throws Exception {
    SignalProfile profile = SignalProfile.load(profile(dir.resolve("profile"), List.of("L1-MIXER"), 86_400));
    Scenario scenario = new Scenario();
    scenario.plant.randomStops = false;
    scenario.seconds = 5;
    Simulator simulator = new Simulator(scenario, ZoneId.of("Asia/Ho_Chi_Minh"),
        Map.of("sensor", new SensorGenerator(new Random(1))), profile);
    try (JsonlSink sink = new JsonlSink(dir.resolve("out"), 0)) {
      simulator.run(sink, SimState.load("none"), OffsetDateTime.parse("2026-11-02T08:00:00+07:00"), true,
          new AtomicBoolean());
    }

    ObjectMapper json = new ObjectMapper();
    int tick = 0;
    for (String line : Files.readAllLines(dir.resolve("out/sensor-readings.jsonl"))) {
      JsonNode record = json.readTree(line);
      if (record.get("machine_id").asText().equals("L1-MIXER")) {
        // 08:00:00 plant time is second 28,800 of the day
        assertEquals(vibration("L1", 28_800 + tick), record.get("vibration").asDouble(), 1e-6);
        tick++;
      }
    }
    assertEquals(5, tick);
  }

  @Test
  void missingDefaultDirectoryMeansConstantMeans(@TempDir Path dir) throws IOException {
    assertNull(Simulator.profile(dir.resolve("absent").toString(), false));
    assertNull(Simulator.profile("none", true));
    assertThrows(IOException.class, () -> Simulator.profile(dir.resolve("absent").toString(), true));
  }
}
