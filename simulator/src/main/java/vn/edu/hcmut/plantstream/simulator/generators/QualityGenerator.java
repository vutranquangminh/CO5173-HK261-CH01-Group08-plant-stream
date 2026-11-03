package vn.edu.hcmut.plantstream.simulator.generators;

import java.time.OffsetDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import vn.edu.hcmut.plantstream.simulator.Emitter;
import vn.edu.hcmut.plantstream.simulator.Generator;
import vn.edu.hcmut.plantstream.simulator.Line;
import vn.edu.hcmut.plantstream.simulator.Tick;

/** QC inspections and MES batch boundaries driven by the same clock and bottle flow as the sensor generator. */
public final class QualityGenerator implements Generator {
  private static final long BATCH_SECONDS = 60;
  private static final String PRODUCT = "WATER_500ML";
  private static final List<String> DEFECTS = List.of("CAP", "LABEL", "FILL");
  private static final List<String> MATERIALS = List.of("BOTTLE", "CAP", "LABEL");
  private static final DateTimeFormatter BATCH_ID = DateTimeFormatter.ofPattern("yyyyMMdd'T'HHmmss");

  private final Random random;
  private final Map<String, Batch> active = new HashMap<>();
  private final Map<String, Long> inspected = new HashMap<>();

  private record Batch(String id, OffsetDateTime start) {}

  public QualityGenerator(Random random) {
    this.random = random;
  }

  @Override
  public void tick(Tick tick, Emitter out) {
    for (Line line : tick.lines()) {
      String lineId = line.id();
      if (tick.number() % BATCH_SECONDS == 0 || !active.containsKey(lineId)) {
        Batch previous = active.get(lineId);
        if (previous != null) {
          batch(out, lineId, previous, tick.ts());
        }
        Batch next = new Batch(lineId + "-" + BATCH_ID.format(tick.ts()), tick.ts());
        active.put(lineId, next);
        batch(out, lineId, next, null);
      }
      long produced = line.bottlesThisTick();
      double multiplier = Math.max(0.0, tick.param("qc.defect_multiplier", 1.0));
      double pressure = line.machine("FILLER").pressure();
      double pressureMultiplier = pressure < 2.7 ? 3.0 : 1.0;
      double rate = Math.min(1.0, 0.01 * multiplier * pressureMultiplier);
      boolean spike = "rising-defects".equals(tick.scenario()) && "L1".equals(lineId)
          && tick.number() >= BATCH_SECONDS;
      for (long i = 0; i < produced; i++) {
        long n = inspected.merge(lineId, 1L, Long::sum);
        // The named QC test scenario has a visible 30% spike, independent of random chance.
        boolean defect = spike ? i < Math.max(1L, produced * 3 / 10) : random.nextDouble() < rate;
        String result = defect ? DEFECTS.get(random.nextInt(DEFECTS.size())) : "OK";
        Map<String, Object> fields = new LinkedHashMap<>();
        fields.put("line", lineId);
        fields.put("bottle_id", lineId + "-" + n);
        fields.put("batch_id", active.get(lineId).id());
        fields.put("result", result);
        fields.put("score", defect ? 0.25 : 0.99);
        out.emit("qc-results", lineId, fields);
      }
    }
  }

  private static void batch(Emitter out, String line, Batch batch, OffsetDateTime end) {
    List<Map<String, Object>> lots = new ArrayList<>();
    for (String material : MATERIALS) {
      lots.add(Map.of("material", material, "lot_id", material + "-" + batch.id()));
    }
    Map<String, Object> fields = new LinkedHashMap<>();
    fields.put("batch_id", batch.id());
    fields.put("line", line);
    fields.put("product", PRODUCT);
    fields.put("start_ts", batch.start());
    fields.put("end_ts", end);
    fields.put("lots", lots);
    out.emit("mes-batches", batch.id(), fields);
  }
}