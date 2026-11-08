package vn.edu.hcmut.plantstream.spark.supply;

import static org.junit.jupiter.api.Assertions.*;
import com.fasterxml.jackson.databind.*;
import java.time.*;
import java.util.*;
import java.util.stream.Stream;
import org.junit.jupiter.api.*;

class SupplyMathTest {
  private static final ObjectMapper JSON=new ObjectMapper();
  private static Object normalized(Object value) {
    if (value instanceof Instant i) return i.toString();
    if (value instanceof LocalDate d) return d.toString();
    if (value instanceof Map<?,?> map) {
      Map<String,Object> result=new TreeMap<>(); map.forEach((k,v)->result.put(k.toString(),normalized(v))); return result;
    }
    if (value instanceof List<?> list) return list.stream().map(SupplyMathTest::normalized).toList();
    return value;
  }
  private static void equal(JsonNode expected,JsonNode actual,String path) {
    if (expected.isNumber()) { assertTrue(actual.isNumber(),path); assertEquals(expected.asDouble(),actual.asDouble(),1e-7,path); }
    else if (expected.isObject()) {
      assertEquals(expected.size(),actual.size(),path);
      expected.fields().forEachRemaining(e->equal(e.getValue(),actual.path(e.getKey()),path+"/"+e.getKey()));
    } else if (expected.isArray()) {
      assertEquals(expected.size(),actual.size(),path);
      for (int i=0;i<expected.size();i++) equal(expected.get(i),actual.get(i),path+"/"+i);
    } else if (expected.isTextual() && expected.asText().endsWith("Z")) {
      assertEquals(Instant.parse(expected.asText()),Instant.parse(actual.asText()),path);
    } else assertEquals(expected,actual,path);
  }
  @TestFactory Stream<DynamicTest> matchesPythonBehaviorAcrossMigration() throws Exception {
    JsonNode cases=JSON.readTree(getClass().getResourceAsStream("/supply-python-parity.json"));
    List<DynamicTest> tests=new ArrayList<>();
    for (JsonNode test : cases) tests.add(DynamicTest.dynamicTest(test.get("name").asText(),()-> {
      Instant asOf=OffsetDateTime.parse(test.get("asOf").asText()).toInstant();
      List<JsonNode> stocks=new ArrayList<>(); Map<String,List<String>> lines=new TreeMap<>();
      for (JsonNode event : test.get("events")) {
        String topic=event.get("topic").asText(); JsonNode value=event.get("value");
        if (SupplyMath.time(value).isAfter(asOf)) continue;
        if (topic.equals("erp-inventory")) stocks.add(value);
        else lines.computeIfAbsent(value.get("line").asText(),k->new ArrayList<>()).add(JSON.writeValueAsString(List.of(topic,value.toString())));
      }
      Map<String,String> snapshots=new TreeMap<>();
      SupplyMath.latest(stocks,s->s.get("material").asText()).forEach((m,s)->snapshots.put(m,s.toString()));
      List<SupplyMath.Part> parts=lines.values().stream().map(events->SupplyMath.line(events,snapshots,test.get("bom").toString(),asOf,true)).toList();
      SupplyMath.Output result=SupplyMath.combine(parts,snapshots,asOf,true);
      // Alert wording is presentation; verify its numeric/identity fields independently.
      JsonNode expected=test.get("expected").deepCopy();
      for (JsonNode alert : expected.get("alerts")) ((com.fasterxml.jackson.databind.node.ObjectNode)alert).remove("message");
      List<Map<String,Object>> alerts=result.alerts().stream().map(a->{Map<String,Object> copy=new LinkedHashMap<>(a);copy.remove("message");return copy;}).toList();
      equal(expected,JSON.valueToTree(normalized(Map.of("inventory",result.inventory(),"alerts",alerts,"forecast",result.forecast()))),test.get("name").asText());
    }));
    return tests.stream();
  }
  @Test void invalidBomFailsBeforeStartingJob() {
    assertThrows(IllegalArgumentException.class,()->SupplyMath.validateBom(SupplyMath.json("{\"WATER\":{\"CAP\":{\"qty_per_bottle\":-1,\"unit\":\"piece\"}}}")));
    assertThrows(IllegalArgumentException.class,()->SupplyMath.validateBom(SupplyMath.json("{}")));
  }
}
