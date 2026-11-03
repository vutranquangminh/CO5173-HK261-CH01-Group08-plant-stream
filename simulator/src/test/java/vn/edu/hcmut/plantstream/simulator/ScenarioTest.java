package vn.edu.hcmut.plantstream.simulator;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.exc.UnrecognizedPropertyException;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ScenarioTest {
  /** Maven runs the tests in the module directory. */
  private static final Path SCENARIOS = Path.of("scenarios");

  @Test
  void everyShippedScenarioLoadsAndValidates() throws IOException {
    List<Path> files;
    try (Stream<Path> list = Files.list(SCENARIOS)) {
      files = list.filter(p -> p.toString().endsWith(".yaml")).sorted().toList();
    }
    assertFalse(files.isEmpty());
    for (Path file : files) {
      Scenario scenario = Scenario.load(file);
      scenario.validate(new Plant(scenario.plant));
      assertEquals(file.getFileName().toString().replace(".yaml", ""), scenario.name, file.toString());
    }
  }

  @Test
  void productionScenarioKeysMapToFields() throws IOException {
    Scenario scenario = Scenario.load(SCENARIOS.resolve("production.yaml"));
    assertFalse(scenario.plant.randomStops);
    assertEquals(600, scenario.seconds);
    Scenario.Event stop = scenario.events.get(0);
    assertEquals("L1-FILLER", stop.machine);
    assertTrue(stop.activeAt(60));
    assertTrue(stop.activeAt(104));
    assertFalse(stop.activeAt(105));
  }

  @Test
  void typoInAKeyFailsTheLoad(@TempDir Path dir) throws IOException {
    Path file = dir.resolve("bad.yaml");
    Files.writeString(file, "name: bad\nplant:\n  mtbf_second: 10\n");
    assertThrows(UnrecognizedPropertyException.class, () -> Scenario.load(file));
  }

  @Test
  void unknownMachineFailsValidation(@TempDir Path dir) throws IOException {
    Path file = dir.resolve("bad.yaml");
    Files.writeString(file, "name: bad\nevents:\n  - {at: 1, type: stop, machine: L9-FILLER}\n");
    Scenario scenario = Scenario.load(file);
    assertThrows(IllegalArgumentException.class, () -> scenario.validate(new Plant(scenario.plant)));
  }
}
