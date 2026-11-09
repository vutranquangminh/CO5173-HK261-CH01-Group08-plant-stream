package vn.edu.hcmut.plantstream.spark.jobs;

import java.nio.file.*;
import java.sql.Date;
import java.sql.Timestamp;
import java.time.*;
import java.util.*;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.api.java.function.VoidFunction2;
import org.apache.spark.sql.*;
import org.apache.spark.sql.streaming.*;
import org.apache.spark.sql.types.*;
import scala.Tuple2;
import vn.edu.hcmut.plantstream.spark.*;
import vn.edu.hcmut.plantstream.spark.supply.*;

/** Kafka -> durable bounded journal -> per-line Spark calculations -> BR7 Cassandra tables. */
public final class MaterialShortage implements Job {
  public static final String NAME="material_shortage";
  static final StructType INVENTORY=new StructType().add("material","string").add("qty_on_hand","double")
      .add("consumed_last_min","double").add("demand_next_8h","double").add("hours_left","double")
      .add("reorder_point","double").add("lead_time_days","int").add("last_event_ts","timestamp");
  static final StructType ALERT=new StructType().add("target","string").add("day","date").add("ts","timestamp")
      .add("kind","string").add("br","string").add("severity","string").add("message","string").add("value","double").add("threshold","double");
  static final StructType FORECAST=new StructType().add("material","string").add("forecast_date","date")
      .add("forecast_qty","double").add("ma7_daily","double").add("qty_on_hand","double")
      .add("reorder_date","date").add("lead_time_days","int").add("generated_ts","timestamp");
  @Override public void run(SparkSession spark) throws Exception { run(spark,false); }
  public static SupplyMath.Output compute(SparkSession spark, SupplyJournal journal, Path root, String bom, boolean forecast) throws Exception {
    Instant asOf=journal.asOf();
    if (asOf == null) return new SupplyMath.Output(List.of(),List.of(),List.of());
    Map<String,String> inventory=journal.inventory();
    String path=journal.export(root.resolve("history.jsonl")).toString();
    // Executors receive one line's retained history, not the whole plant on the driver.
    List<SupplyMath.Part> parts=JavaSparkContext.fromSparkContext(spark.sparkContext()).textFile(path,3)
        .mapToPair(text -> {
          var envelope=SupplyMath.json(text);
          return new Tuple2<>(SupplyMath.json(envelope.get(1).asText()).get("line").asText(),text);
        }).groupByKey(3).map(group -> SupplyMath.line(group._2,inventory,bom,asOf,forecast)).collect();
    return SupplyMath.combine(parts,inventory,asOf,forecast);
  }
  public static Dataset<Row> frame(SparkSession spark, List<Map<String,Object>> values, StructType schema) {
    List<Row> rows=new ArrayList<>();
    for (Map<String,Object> value : values) {
      Object[] cells=Arrays.stream(schema.fieldNames()).map(value::get).map(v ->
          v instanceof Instant i ? Timestamp.from(i) : v instanceof LocalDate d ? Date.valueOf(d) : v).toArray();
      rows.add(RowFactory.create(cells));
    }
    return spark.createDataFrame(rows,schema);
  }
  public static void write(SparkSession spark, SupplyMath.Output output, boolean forecast) {
    writeTo(spark,output,forecast,Config.KEYSPACE);
  }
  public static void writeTo(SparkSession spark, SupplyMath.Output output, boolean forecast, String keyspace) {
    if (forecast) {
      if (!output.forecast().isEmpty()) {
        // Explicitly clear corrected known values that have become unknown. Connector's default ignores nulls.
        frame(spark,output.forecast(),FORECAST).withColumn("write_ts",org.apache.spark.sql.functions.current_timestamp())
            .write().format("org.apache.spark.sql.cassandra").mode("append").option("keyspace",keyspace)
            .option("table","material_forecast").option("spark.cassandra.output.ignoreNulls","false").save();
      }
    } else {
      if (!output.inventory().isEmpty()) frame(spark,output.inventory(),INVENTORY)
          .withColumn("write_ts",org.apache.spark.sql.functions.current_timestamp()).write().format("org.apache.spark.sql.cassandra")
          .mode("append").option("keyspace",keyspace).option("table","inventory_now")
          .option("spark.cassandra.output.ignoreNulls","false").save();
      if (!output.alerts().isEmpty()) frame(spark,output.alerts(),ALERT)
          .withColumn("write_ts",org.apache.spark.sql.functions.current_timestamp()).write().format("org.apache.spark.sql.cassandra")
          .mode("append").option("keyspace",keyspace).option("table","alerts").save();
    }
  }
  static void run(SparkSession spark, boolean forecast) throws Exception {
    if (!Set.of("plant","plant_b").contains(Config.KEYSPACE)) throw new IllegalArgumentException("supply keyspace must be plant or plant_b");
    String name=forecast ? MaterialForecast.NAME : NAME;
    String bom=Files.readString(Path.of(Config.env("SUPPLY_BOM","simulator/bom.json")));
    SupplyMath.validateBom(SupplyMath.json(bom));
    // Separate offsets from the previous Python serialization; replay Kafka without deleting old checkpoints.
    Path root=Path.of(Config.checkpointDir(name,"java-v1"));
    Files.createDirectories(root);
    try (SupplyJournal journal=new SupplyJournal(root.resolve("journal.sqlite"),Integer.parseInt(Config.env("SUPPLY_MAX_EVENTS","2500000")))) {
      Dataset<Row> input=spark.readStream().format("kafka").option("kafka.bootstrap.servers",Config.KAFKA_BOOTSTRAP)
          .option("subscribe","erp-inventory,production-plan,sensor-readings")
          .option("startingOffsets",vn.edu.hcmut.plantstream.spark.Streams.startingOffsets(Config.STARTING_OFFSETS,"erp-inventory","production-plan","sensor-readings"))
          .option("maxOffsetsPerTrigger",Config.env("SUPPLY_MAX_BATCH","100000")).load()
          .selectExpr("topic","CAST(key AS STRING) AS key","CAST(value AS STRING) AS value");
      DataStreamWriter<Row> writer=input.writeStream().queryName(name).option("checkpointLocation",root.resolve("offsets").toString())
          .foreachBatch((VoidFunction2<Dataset<Row>,Long>)(batch,id) -> {
            long started=System.nanoTime();
            AtomicLong inputRows=new AtomicLong();
            Iterator<Row> rows=batch.toLocalIterator();
            journal.ingest(new Iterator<SupplyJournal.Event>() {
              public boolean hasNext() { return rows.hasNext(); }
              public SupplyJournal.Event next() { Row r=rows.next(); inputRows.incrementAndGet(); return new SupplyJournal.Event(r.getAs("topic"),r.getAs("key"),r.getAs("value")); }
            },id);
            SupplyMath.Output output=compute(spark,journal,root,bom,forecast);
            write(spark,output,forecast);
            // This marker confirms sink writes returned; it does not claim cross-table atomicity or offset commit.
            System.out.println("SUPPLY_BATCH_WRITTEN "+new com.fasterxml.jackson.databind.ObjectMapper().writeValueAsString(
                Map.of("job",name,"keyspace",Config.KEYSPACE,"batch_id",id,"input_rows",inputRows.get(),
                    "as_of",String.valueOf(journal.asOf()),"inventory_rows",output.inventory().size(),
                    "alert_rows",output.alerts().size(),"forecast_rows",output.forecast().size(),
                    "duration_ms",(System.nanoTime()-started)/1000000,"written_at",Instant.now().toString())));
          });
      StreamingQuery query=(Config.isBatch() ? writer.trigger(Trigger.AvailableNow())
          : writer.trigger(Trigger.ProcessingTime(Config.TRIGGER_SECONDS+" seconds"))).start();
      query.awaitTermination();
    }
  }
}
