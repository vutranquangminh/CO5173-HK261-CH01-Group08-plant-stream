package vn.edu.hcmut.plantstream.simulator.contract;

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

/**
 * Example {@code qc-results} and {@code mes-batches} records for {@code contracts/samples/}: a 10-minute batch
 * per line and one inspection per bottle with a flat 2 % defect rate.
 *
 * <p>Only shows the record shapes; it is not registered in {@code Generators}. The real generator (#15) replaces
 * it and adds the defect story (filler pressure, capper vibration).
 */
public final class ExampleQuality implements Generator {
  static final long BATCH_SECONDS = 600;
  static final String PRODUCT = "WATER_500ML";
  private static final List<String> DEFECTS = List.of("CAP", "LABEL", "FILL");
  private static final List<String> MATERIALS = List.of("BOTTLE", "CAP", "LABEL");
  private static final DateTimeFormatter BATCH_TS = DateTimeFormatter.ofPattern("yyyyMMdd'T'HHmmss");

  private final Random random;
  private final Map<String, String> batchIds = new HashMap<>();
  private final Map<String, OffsetDateTime> batchStarts = new HashMap<>();
  private final Map<String, Long> inspected = new HashMap<>();

  public ExampleQuality(Random random) {
    this.random = random;
  }

  @Override
  public void tick(Tick tick, Emitter out) {
    for (Line line : tick.lines()) {
      if (tick.number() % BATCH_SECONDS == 0) {
        if (batchIds.containsKey(line.id())) {
          batch(out, line.id(), tick.ts());
        }
        batchIds.put(line.id(), line.id() + "-" + BATCH_TS.format(tick.ts()));
        batchStarts.put(line.id(), tick.ts());
        batch(out, line.id(), null);
      }
      for (long i = 0; i < line.bottlesThisTick(); i++) {
        long n = inspected.merge(line.id(), 1L, Long::sum);
        boolean defect = random.nextDouble() < 0.02 * tick.param("qc.defect_multiplier", 1.0);
        Map<String, Object> fields = new LinkedHashMap<>();
        fields.put("line", line.id());
        fields.put("bottle_id", line.id() + "-" + n);
        fields.put("batch_id", batchIds.get(line.id()));
        fields.put("result", defect ? DEFECTS.get(random.nextInt(DEFECTS.size())) : "OK");
        double score = defect ? 0.1 + 0.4 * random.nextDouble() : 0.9 + 0.1 * random.nextDouble();
        fields.put("score", Math.round(score * 1000) / 1000.0);
        out.emit("qc-results", line.id(), fields);
      }
    }
  }

  /** The start record ({@code end} null) or the end record of the current batch of {@code line}. */
  private void batch(Emitter out, String line, OffsetDateTime end) {
    String batchId = batchIds.get(line);
    OffsetDateTime start = batchStarts.get(line);
    List<Map<String, Object>> lots = new ArrayList<>();
    for (String material : MATERIALS) {
      Map<String, Object> lot = new LinkedHashMap<>();
      lot.put("material", material);
      lot.put("lot_id", material + "-" + start.toLocalDate().toString().replace("-", ""));
      lots.add(lot);
    }
    Map<String, Object> fields = new LinkedHashMap<>();
    fields.put("batch_id", batchId);
    fields.put("line", line);
    fields.put("product", PRODUCT);
    fields.put("start_ts", start);
    fields.put("end_ts", end);
    fields.put("lots", lots);
    out.emit("mes-batches", batchId, fields);
  }
}
