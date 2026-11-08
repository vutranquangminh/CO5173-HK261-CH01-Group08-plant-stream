package vn.edu.hcmut.plantstream.simulator;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import org.junit.jupiter.api.Test;

class PlantTest {
  private static Scenario.Event event(String type, long at, long duration) {
    Scenario.Event event = new Scenario.Event();
    event.type = type;
    event.at = at;
    event.duration = duration;
    return event;
  }

  private static Scenario scenario(Scenario.Event... events) {
    Scenario scenario = new Scenario();
    scenario.plant.randomStops = false;
    scenario.events = new ArrayList<>(List.of(events));
    return scenario;
  }

  @Test
  void stoppedMachineHaltsItsLineOnly() {
    Scenario.Event stop = event(Scenario.Event.STOP, 2, 3);
    stop.machine = "L1-FILLER";
    Scenario scenario = scenario(stop);
    Plant plant = new Plant(scenario.plant);
    scenario.validate(plant);
    Random random = new Random(1);

    List<Long> l1 = new ArrayList<>();
    for (long tick = 0; tick < 7; tick++) {
      plant.step(tick, scenario.activeAt(tick), random);
      l1.add(plant.line("L1").bottleCount());
      boolean stopped = tick >= 2 && tick < 5;
      assertEquals(stopped ? Machine.STOP : Machine.RUN, plant.machine("L1-FILLER").state(), "tick " + tick);
      assertEquals(Machine.RUN, plant.machine("L1-MIXER").state(), "blocked machines still report RUN");
      assertEquals(!stopped, plant.line("L1").flowing(), "tick " + tick);
      assertTrue(plant.line("L2").flowing());
    }
    assertEquals(l1.get(1), l1.get(4), "no bottle leaves L1 while its filler is stopped");
    assertTrue(l1.get(6) > l1.get(4));
  }

  @Test
  void countersOfALineAdvanceTogetherAndNeverDecrease() {
    Scenario scenario = scenario();
    Plant plant = new Plant(scenario.plant);
    Random random = new Random(2);
    long previous = 0;
    long total = 0;
    for (long tick = 0; tick < 600; tick++) {
      plant.step(tick, scenario.activeAt(tick), random);
      Line line = plant.line("L2");
      for (Machine machine : line.machines()) {
        assertEquals(line.bottleCount(), machine.bottleCount());
      }
      assertEquals(previous + line.bottlesThisTick(), line.bottleCount());
      assertTrue(line.bottlesThisTick() <= 10, "never above the rated speed");
      previous = line.bottleCount();
      total += line.bottlesThisTick();
    }
    // speed 0.95 of 10 bottles/s
    assertEquals(5700, total, 120);
  }

  @Test
  void jamKeepsEveryMachineRunningButMovesNoBottle() {
    Scenario.Event jam = event(Scenario.Event.JAM, 1, 2);
    jam.line = "L2";
    Scenario scenario = scenario(jam);
    Plant plant = new Plant(scenario.plant);
    Random random = new Random(3);
    plant.step(0, scenario.activeAt(0), random);
    long before = plant.line("L2").bottleCount();
    for (long tick = 1; tick < 3; tick++) {
      plant.step(tick, scenario.activeAt(tick), random);
      assertFalse(plant.line("L2").flowing());
      for (Machine machine : plant.line("L2").machines()) {
        assertEquals(Machine.RUN, machine.state());
      }
    }
    assertEquals(before, plant.line("L2").bottleCount());
  }

  @Test
  void slowLineMakesFewerBottles() {
    Scenario.Event slow = event(Scenario.Event.SLOW, 0, 0);
    slow.line = "L3";
    slow.factor = 0.5;
    Scenario scenario = scenario(slow);
    Plant plant = new Plant(scenario.plant);
    Random random = new Random(4);
    for (long tick = 0; tick < 100; tick++) {
      plant.step(tick, scenario.activeAt(tick), random);
    }
    assertEquals(950, plant.line("L1").bottleCount(), 30);
    assertEquals(475, plant.line("L3").bottleCount(), 20);
  }

  @Test
  void degradeRaisesVibrationTempAndCurrent() {
    Scenario.Event degrade = event(Scenario.Event.DEGRADE, 0, 0);
    degrade.machine = "L3-MIXER";
    degrade.rate = 0.01;
    Scenario scenario = scenario(degrade);
    Plant plant = new Plant(scenario.plant);
    Random random = new Random(5);
    for (long tick = 0; tick <= 100; tick++) {
      plant.step(tick, scenario.activeAt(tick), random);
    }
    // drift = 0.01 x 100 = 1: vibration about 0.9, temp about 65, current about 18
    Machine mixer = plant.machine("L3-MIXER");
    assertEquals(0.9, mixer.vibration(), 0.15);
    assertEquals(65, mixer.temp(), 6);
    assertEquals(18, mixer.current(), 3);
    assertEquals(0.45, plant.machine("L1-MIXER").vibration(), 0.15);
  }

  @Test
  void randomStopsAreRepaired() {
    Scenario scenario = new Scenario();
    scenario.plant.mtbfSeconds = 100;
    scenario.plant.mttrSeconds = 10;
    Plant plant = new Plant(scenario.plant);
    Random random = new Random(6);
    int stoppedSeconds = 0;
    for (long tick = 0; tick < 10_000; tick++) {
      plant.step(tick, scenario.activeAt(tick), random);
      stoppedSeconds += plant.machine("L1-CAPPER").running() ? 0 : 1;
    }
    // availability about MTBF / (MTBF + MTTR) = 0.9, so roughly 900 stopped seconds
    assertEquals(900, stoppedSeconds, 450);
  }
}
