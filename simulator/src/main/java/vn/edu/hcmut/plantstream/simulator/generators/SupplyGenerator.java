package vn.edu.hcmut.plantstream.simulator.generators;

import java.time.LocalDate;
import java.util.*;
import vn.edu.hcmut.plantstream.simulator.*;

/** Real #24 supply plugin: physical receipts and LABELER output share the simulator's clock and checkpoint. */
public final class SupplyGenerator implements Generator {
  public static final String PRODUCT="WATER_500ML";
  private static final List<String> MATERIALS=List.of("BOTTLE","CAP","LABEL");
  private final Map<String,Double> onHand=new TreeMap<>();
  private long lastReceipt=-1;
  public SupplyGenerator(Random random) { MATERIALS.forEach(m -> onHand.put(m,400000.0)); }
  @Override public void restore(Map<String,Double> state) {
    MATERIALS.forEach(m -> { if (state.containsKey(m)) onHand.put(m,state.get(m)); });
    lastReceipt=state.getOrDefault("last_receipt",-1.0).longValue();
  }
  @Override public Map<String,Double> checkpoint() {
    Map<String,Double> state=new TreeMap<>(onHand); state.put("last_receipt",(double)lastReceipt); return state;
  }
  @Override public void tick(Tick tick, Emitter out) {
    long consumed=tick.lines().stream().mapToLong(Line::bottlesThisTick).sum();
    long second=tick.ts().toEpochSecond();
    boolean snapshot=tick.number()==0 || second%300==0;
    boolean receipt=second%14400==0 && second>lastReceipt && tick.param("erp.receipt_cut",0)<1;
    if (receipt) lastReceipt=second;
    for (String material : MATERIALS) {
      double received=receipt ? 150000 : 0;
      double stock=Math.max(0,onHand.get(material)+received-consumed);
      onHand.put(material,stock);
      if (snapshot || receipt) out.emit("erp-inventory",material,Map.of("material",material,"qty_received",received,
          "qty_on_hand",stock,"reorder_point",100000.0,"lead_time_days",2));
    }
    if (tick.number()==0 || tick.ts().toLocalTime().toSecondOfDay()==0) {
      LocalDate today=tick.ts().toLocalDate();
      for (int day=0; day<7; day++) for (String shift : List.of("A","B","C")) for (Line line : tick.lines())
        out.emit("production-plan",line.id(),Map.of("shift_date",today.plusDays(day),"shift",shift,"line",line.id(),
            "product",PRODUCT,"target_bottles",Math.max(0,(long)tick.param("supply.shift_target",259200))));
    }
  }
}
