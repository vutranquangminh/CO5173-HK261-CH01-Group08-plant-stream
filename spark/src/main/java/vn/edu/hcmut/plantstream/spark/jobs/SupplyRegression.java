package vn.edu.hcmut.plantstream.spark.jobs;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.file.*;
import java.time.*;
import java.util.*;
import org.apache.spark.sql.*;
import vn.edu.hcmut.plantstream.spark.*;
import vn.edu.hcmut.plantstream.spark.supply.*;

/** Real Spark/Cassandra correction and sink-retry regression. tools/check_supply_java.py owns disposable schema. */
public final class SupplyRegression implements Job {
  public static final String NAME="supply_regression";
  private static final ObjectMapper JSON=new ObjectMapper();
  private static final OffsetDateTime NOW=OffsetDateTime.parse("2026-11-08T00:00:00+07:00");
  private static final String BOM="{\"WATER\":{\"CAP\":{\"qty_per_bottle\":1,\"unit\":\"piece\"}},\"OTHER\":{\"CAP\":{\"qty_per_bottle\":2,\"unit\":\"piece\"}}}";
  private static SupplyJournal.Event event(String topic,String key,OffsetDateTime ts,long seq,Map<String,Object> fields) throws Exception {
    Map<String,Object> value=new TreeMap<>(fields);value.put("ts",ts.toString());value.put("seq_no",seq);
    return new SupplyJournal.Event(topic,key,JSON.writeValueAsString(value));
  }
  private static SupplyJournal.Event plan(OffsetDateTime ts,long seq,LocalDate day,String product) throws Exception {
    return event("production-plan","L1",ts,seq,Map.of("shift_date",day.toString(),"shift","A","line","L1","product",product,"target_bottles",1100));
  }
  private static SupplyJournal.Event sensor(OffsetDateTime ts,long seq,long count) throws Exception {
    return event("sensor-readings","L1-LABELER",ts,seq,Map.of("line","L1","machine_id","L1-LABELER","bottle_count",count));
  }
  private static SupplyJournal.Event stock(OffsetDateTime ts,long seq) throws Exception {
    return event("erp-inventory","CAP",ts,seq,Map.of("material","CAP","qty_on_hand",10000,"qty_received",0,"reorder_point",2000,"lead_time_days",2));
  }
  private static Row read(SparkSession spark,String keyspace) {
    List<Row> rows=spark.read().format("org.apache.spark.sql.cassandra").option("keyspace",keyspace).option("table","material_forecast").load()
        .where("material='CAP' AND forecast_date='2026-11-10'").collectAsList();
    if(rows.size()!=1) throw new AssertionError("expected one forecast row, got "+rows.size());return rows.get(0);
  }
  private static void mean(SparkSession spark,String keyspace,Double expected) {
    Double actual=read(spark,keyspace).getAs("ma7_daily");
    if(expected==null ? actual!=null : actual==null || Math.abs(expected-actual)>1e-8) throw new AssertionError("mean expected "+expected+", got "+actual);
  }
  @Override public void run(SparkSession spark) throws Exception {
    String ks=Config.env("SUPPLY_TEST_KEYSPACE","");
    if(!ks.matches("supply_it_[a-f0-9]{12}")) throw new IllegalArgumentException("requires disposable SUPPLY_TEST_KEYSPACE");
    Files.createDirectories(Path.of(Config.CHECKPOINT_ROOT));
    Path root=Files.createTempDirectory(Path.of(Config.CHECKPOINT_ROOT),"supply-regression-");
    List<SupplyJournal.Event> batch=new ArrayList<>();
    for(int day=0;day<8;day++) {
      OffsetDateTime ts=NOW.minusDays(7-day);batch.add(sensor(ts,day+1,day*1100));
      if(day<7)batch.add(plan(ts,day+1,ts.toLocalDate(),"WATER"));
    }
    batch.add(stock(NOW,1));
    try(var journal=new SupplyJournal(root.resolve("journal.sqlite"),2500000)) {
      journal.ingest(batch.iterator(),0);MaterialShortage.writeTo(spark,MaterialShortage.compute(spark,journal,root,BOM,true),true,ks);mean(spark,ks,1100.0);
    }
    try(var journal=new SupplyJournal(root.resolve("journal.sqlite"),2500000)) {
      Collections.reverse(batch);journal.ingest(batch.iterator(),0);
      MaterialShortage.writeTo(spark,MaterialShortage.compute(spark,journal,root,BOM,true),true,ks);mean(spark,ks,1100.0);
      long count=spark.read().format("org.apache.spark.sql.cassandra").option("keyspace",ks).option("table","material_forecast").load().count();
      if(count!=3)throw new AssertionError("replay duplicated forecasts");
      journal.ingest(List.of(plan(NOW,99,NOW.minusDays(7).toLocalDate(),"OTHER")).iterator(),1);
      MaterialShortage.writeTo(spark,MaterialShortage.compute(spark,journal,root,BOM,true),true,ks);mean(spark,ks,8800.0/7);
      journal.ingest(List.of(stock(NOW.plusDays(1),2)).iterator(),2);
      MaterialShortage.writeTo(spark,MaterialShortage.compute(spark,journal,root,BOM,true),true,ks);mean(spark,ks,null);
      if(!read(spark,ks).isNullAt(read(spark,ks).fieldIndex("reorder_date")))throw new AssertionError("stale reorder date survived null correction");
      journal.ingest(List.of(sensor(NOW.plusDays(1),99,8800),plan(NOW,100,NOW.toLocalDate(),"WATER")).iterator(),3);
      MaterialShortage.writeTo(spark,MaterialShortage.compute(spark,journal,root,BOM,true),true,ks);mean(spark,ks,1100.0);
    }
    System.out.println("SUPPLY_REGRESSION_PASSED: known mean, crash/retry, correction, known-to-null, null-to-known");
  }
}
