package vn.edu.hcmut.plantstream.simulator.contract;

import java.time.LocalDate;
import java.time.LocalTime;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import vn.edu.hcmut.plantstream.simulator.Emitter;
import vn.edu.hcmut.plantstream.simulator.Generator;
import vn.edu.hcmut.plantstream.simulator.Line;
import vn.edu.hcmut.plantstream.simulator.Tick;

/**
 * Example {@code erp-inventory} and {@code production-plan} records for {@code contracts/samples/}: a stock
 * snapshot per material every 5 minutes (consumption = bottles that left the lines x BOM of 1 per material,
 * a receipt every 4 hours) and a 7-day shift plan per line.
 *
 * <p>Only shows the record shapes; it is not registered in {@code Generators}. The real generator (#24) replaces it.
 */
public final class ExampleSupply implements Generator {
  static final long SNAPSHOT_SECONDS = 300;
  static final long RECEIPT_SECONDS = 4 * 3600;
  static final double RECEIPT_QTY = 150_000;
  static final double REORDER_POINT = 100_000;
  static final int LEAD_TIME_DAYS = 2;
  static final int PLAN_DAYS = 7;
  /** 8 hours at 90 % of 10 bottles/s. */
  static final int SHIFT_TARGET = 259_200;
  private static final List<String> MATERIALS = List.of("BOTTLE", "CAP", "LABEL");
  private static final List<String> SHIFTS = List.of("A", "B", "C");

  private final Map<String, Double> onHand = new LinkedHashMap<>();
  private long lastCount = -1;

  public ExampleSupply(Random random) {
    for (String material : MATERIALS) {
      onHand.put(material, 400_000.0);
    }
  }

  @Override
  public void tick(Tick tick, Emitter out) {
    long count = 0;
    for (Line line : tick.lines()) {
      count += line.bottleCount();
    }
    if (tick.number() % SNAPSHOT_SECONDS == 0) {
      long consumed = lastCount < 0 ? 0 : count - lastCount;
      lastCount = count;
      boolean receipt = tick.number() % RECEIPT_SECONDS == 0 && tick.param("erp.receipt_cut", 0) < 1;
      for (String material : MATERIALS) {
        double received = receipt ? RECEIPT_QTY : 0;
        double stock = onHand.merge(material, received - consumed, Double::sum);
        Map<String, Object> fields = new LinkedHashMap<>();
        fields.put("material", material);
        fields.put("qty_received", received);
        fields.put("qty_on_hand", stock);
        fields.put("reorder_point", REORDER_POINT);
        fields.put("lead_time_days", LEAD_TIME_DAYS);
        out.emit("erp-inventory", material, fields);
      }
    }
    LocalDate today = tick.ts().toLocalDate();
    if (tick.number() == 0) {
      for (int day = 0; day < PLAN_DAYS; day++) {
        plan(tick, out, today.plusDays(day));
      }
    } else if (tick.ts().toLocalTime().equals(LocalTime.MIDNIGHT)) {
      plan(tick, out, today.plusDays(PLAN_DAYS - 1));
    }
  }

  private static void plan(Tick tick, Emitter out, LocalDate date) {
    for (String shift : SHIFTS) {
      for (Line line : tick.lines()) {
        Map<String, Object> fields = new LinkedHashMap<>();
        fields.put("shift_date", date);
        fields.put("shift", shift);
        fields.put("line", line.id());
        fields.put("product", ExampleQuality.PRODUCT);
        fields.put("target_bottles", SHIFT_TARGET);
        out.emit("production-plan", line.id(), fields);
      }
    }
  }
}
