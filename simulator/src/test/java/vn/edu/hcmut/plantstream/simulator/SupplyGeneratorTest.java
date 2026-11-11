package vn.edu.hcmut.plantstream.simulator;

import static org.junit.jupiter.api.Assertions.*;
import com.fasterxml.jackson.databind.*;
import java.nio.file.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import vn.edu.hcmut.plantstream.simulator.generators.Generators;

class SupplyGeneratorTest {
  private static final ObjectMapper JSON=new ObjectMapper();
  private static final OffsetDateTime START=OffsetDateTime.parse("2026-11-08T00:00:00+07:00");
  private static void run(Scenario scenario,Path output,SimState state,OffsetDateTime start) throws Exception {
    try(var sink=new JsonlSink(output,0)) { new Simulator(scenario,ZoneId.of("Asia/Ho_Chi_Minh")).run(sink,state,start,true,new AtomicBoolean()); }
  }
  @Test void registeredSupplyPluginPublishesContractTopicsAndUsesLabelerOutput(@TempDir Path root) throws Exception {
    assertTrue(Generators.ALL.containsKey("supply"));
    Scenario scenario=new Scenario(); scenario.seconds=301; scenario.generators=List.of("sensor","supply"); scenario.plant.randomStops=false;
    run(scenario,root,SimState.load("none"),START);
    List<String> inventory=Files.readAllLines(root.resolve("erp-inventory.jsonl"));
    assertEquals(6,inventory.size());
    var first=JSON.readTree(inventory.get(0)); var last=JSON.readTree(inventory.get(3));
    Map<String,Long> firstCounts=new HashMap<>(),lastCounts=new HashMap<>();
    for(String text:Files.readAllLines(root.resolve("sensor-readings.jsonl"))) {
      var sensor=JSON.readTree(text); String machine=sensor.get("machine_id").asText();
      if(machine.endsWith("LABELER")) { firstCounts.putIfAbsent(machine,sensor.get("bottle_count").asLong());lastCounts.put(machine,sensor.get("bottle_count").asLong()); }
    }
    long consumed=lastCounts.entrySet().stream().mapToLong(e->e.getValue()-firstCounts.get(e.getKey())).sum();
    assertEquals(first.get("qty_on_hand").asDouble()-consumed,last.get("qty_on_hand").asDouble());
    assertEquals(63,Files.readAllLines(root.resolve("production-plan.jsonl")).size());
  }
  @Test void givenRestartWhenResumingThenInventoryAndSequencesContinue(@TempDir Path root) throws Exception {
    Scenario scenario=new Scenario();scenario.seconds=30;scenario.generators=List.of("sensor","supply");scenario.plant.randomStops=false;
    String file=root.resolve("state.json").toString();
    run(scenario,root.resolve("first"),SimState.load(file),START);
    SimState resumed=SimState.load(file);
    run(scenario,root.resolve("second"),resumed,START.plusSeconds(30));
    var before=JSON.readTree(Files.readAllLines(root.resolve("first/erp-inventory.jsonl")).get(0));
    var after=JSON.readTree(Files.readAllLines(root.resolve("second/erp-inventory.jsonl")).get(0));
    assertEquals(2,after.get("seq_no").asLong());
    assertTrue(after.get("qty_on_hand").asDouble()<before.get("qty_on_hand").asDouble());
    assertEquals(0,after.get("qty_received").asDouble());
  }
  @Test void finiteFixtureReplaysSameIdentitiesAndRevisesNextDayHistory() {
    var once=SupplyFixture.records(START,1000);
    assertEquals(once,SupplyFixture.records(START,1000));assertEquals(25,once.size());
    var next=SupplyFixture.records(START.plusDays(1),2000);
    assertTrue(next.get(0).value().get("seq_no").equals(2000L));
    assertThrows(IllegalArgumentException.class,()->SupplyFixture.records(START.plusSeconds(1),1));
  }
}
