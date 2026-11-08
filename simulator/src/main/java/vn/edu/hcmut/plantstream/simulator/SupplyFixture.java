package vn.edu.hcmut.plantstream.simulator;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.file.*;
import java.time.*;
import java.time.format.DateTimeFormatter;
import java.util.*;

/** Controlled seven-day BR7/BR8 fixture; independent from live simulator identities and checkpoints. */
public final class SupplyFixture {
  private static final ObjectMapper JSON=new ObjectMapper();
  private static final DateTimeFormatter TS=DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSSXXX");
  private static final ZoneId ZONE=ZoneId.of("Asia/Ho_Chi_Minh");
  private static final int[] DAILY={1000,1100,1200,1000,1300,1100,1000};
  private SupplyFixture() {}
  public record Envelope(String topic,String key,Map<String,Object> value) {}
  public static List<Envelope> records(OffsetDateTime anchor,long first) {
    if (!anchor.getOffset().equals(ZoneOffset.ofHours(7)) || !anchor.toLocalTime().equals(LocalTime.MIDNIGHT) || first<1)
      throw new IllegalArgumentException("fixture requires +07:00 midnight and positive sequence");
    List<Envelope> result=new ArrayList<>(); long seq=first,counter=0;
    for (int day=0;day<7;day++) {
      OffsetDateTime start=anchor.minusDays(7-day);
      result.add(event("production-plan","L1",start,seq++,Map.of("line","L1","shift_date",start.toLocalDate().toString(),"shift","A","product","WATER_500ML","target_bottles",DAILY[day])));
      result.add(sensor(start,seq++,counter)); counter+=DAILY[day]; result.add(sensor(start.plusDays(1),seq++,counter));
    }
    for (String material : List.of("CAP","BOTTLE","LABEL")) result.add(event("erp-inventory",material,anchor,seq++,
        Map.of("material",material,"qty_on_hand",10000.0,"qty_received",0.0,"reorder_point",2000.0,"lead_time_days",2)));
    result.add(event("production-plan","L1",anchor,seq,Map.of("line","L1","shift_date",anchor.toLocalDate().toString(),"shift","A","product","WATER_500ML","target_bottles",12000)));
    return result;
  }
  private static Envelope sensor(OffsetDateTime ts,long seq,long count) {
    return event("sensor-readings","L1-LABELER",ts,seq,Map.of("line","L1","machine_id","L1-LABELER","state","RUN","bottle_count",count,
        "vibration",0.4,"temp",55.0,"pressure",3.2,"current",12.0));
  }
  private static Envelope event(String topic,String key,OffsetDateTime ts,long seq,Map<String,Object> fields) {
    Map<String,Object> value=new TreeMap<>(fields); value.put("ts",TS.format(ts)); value.put("seq_no",seq); return new Envelope(topic,key,value);
  }
  public static void main(String[] args) throws Exception {
    Map<String,String> opts=Simulator.parse(args);
    OffsetDateTime anchor=OffsetDateTime.parse(opts.getOrDefault("--anchor",LocalDate.now(ZONE)+"T00:00:00+07:00"));
    long first=Long.parseLong(opts.getOrDefault("--seq-start",Long.toString((anchor.toLocalDate().toEpochDay()+719163)*1000+101)));
    List<Envelope> records=records(anchor,first);
    if (opts.containsKey("--bootstrap")) {
      try (Sink sink=new KafkaSink(opts.get("--bootstrap"))) {
        for (Envelope e : records) sink.send(e.topic,e.key,JSON.writeValueAsString(e.value));
        sink.flush();
      }
      System.out.println("Acknowledged "+records.size()+" supply records");
    } else {
      StringBuilder text=new StringBuilder();
      for (Envelope e : records) text.append(JSON.writeValueAsString(e)).append('\n');
      if (opts.containsKey("--output")) Files.writeString(Path.of(opts.get("--output")),text);
      else System.out.print(text);
    }
  }
}
