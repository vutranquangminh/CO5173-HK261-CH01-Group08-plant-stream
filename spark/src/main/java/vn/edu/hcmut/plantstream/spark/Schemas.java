package vn.edu.hcmut.plantstream.spark;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;

/**
 * JSON schemas of the five Kafka topics; must match the contract in {@code contracts/}.
 *
 * <p>{@code ts} is the event time as ISO-8601 with an offset, e.g. {@code 2026-10-28T09:15:02.123+07:00}. Every
 * record carries a {@code seq_no} that increases per producer, used to measure loss and duplicates. When the
 * contract changes, update this class in the same PR.
 */
public final class Schemas {
  public static final String SENSOR = "sensor-readings";
  public static final String QC = "qc-results";
  public static final String MES = "mes-batches";
  public static final String ERP = "erp-inventory";
  public static final String PLAN = "production-plan";

  public static final StructType SENSOR_SCHEMA = new StructType()
      .add("ts", DataTypes.TimestampType)
      .add("line", DataTypes.StringType)
      .add("machine_id", DataTypes.StringType)
      .add("seq_no", DataTypes.LongType)
      .add("state", DataTypes.StringType) // RUN | STOP
      .add("bottle_count", DataTypes.LongType) // cumulative counter per machine
      .add("vibration", DataTypes.DoubleType)
      .add("temp", DataTypes.DoubleType)
      .add("pressure", DataTypes.DoubleType)
      .add("current", DataTypes.DoubleType);

  public static final StructType QC_SCHEMA = new StructType()
      .add("ts", DataTypes.TimestampType)
      .add("line", DataTypes.StringType)
      .add("seq_no", DataTypes.LongType)
      .add("bottle_id", DataTypes.StringType)
      .add("batch_id", DataTypes.StringType)
      .add("result", DataTypes.StringType) // OK or a defect code
      .add("score", DataTypes.DoubleType);

  public static final StructType MES_SCHEMA = new StructType()
      .add("ts", DataTypes.TimestampType)
      .add("seq_no", DataTypes.LongType)
      .add("batch_id", DataTypes.StringType)
      .add("line", DataTypes.StringType)
      .add("product", DataTypes.StringType)
      .add("start_ts", DataTypes.TimestampType)
      .add("end_ts", DataTypes.TimestampType) // null while the batch is running
      .add("lots", DataTypes.createArrayType(new StructType()
          .add("material", DataTypes.StringType)
          .add("lot_id", DataTypes.StringType)));

  public static final StructType ERP_SCHEMA = new StructType()
      .add("ts", DataTypes.TimestampType)
      .add("seq_no", DataTypes.LongType)
      .add("material", DataTypes.StringType)
      .add("qty_received", DataTypes.DoubleType)
      .add("qty_on_hand", DataTypes.DoubleType)
      .add("reorder_point", DataTypes.DoubleType)
      .add("lead_time_days", DataTypes.IntegerType);

  public static final StructType PLAN_SCHEMA = new StructType()
      .add("ts", DataTypes.TimestampType)
      .add("seq_no", DataTypes.LongType)
      .add("shift_date", DataTypes.StringType) // yyyy-MM-dd
      .add("shift", DataTypes.StringType) // A | B | C
      .add("line", DataTypes.StringType)
      .add("product", DataTypes.StringType)
      .add("target_bottles", DataTypes.IntegerType);

  /** Topic name to schema, in contract order. */
  public static final Map<String, StructType> TOPICS = topics();

  private Schemas() {}

  public static StructType of(String topic) {
    StructType schema = TOPICS.get(topic);
    if (schema == null) {
      throw new IllegalArgumentException("unknown topic " + topic);
    }
    return schema;
  }

  private static Map<String, StructType> topics() {
    Map<String, StructType> topics = new LinkedHashMap<>();
    topics.put(SENSOR, SENSOR_SCHEMA);
    topics.put(QC, QC_SCHEMA);
    topics.put(MES, MES_SCHEMA);
    topics.put(ERP, ERP_SCHEMA);
    topics.put(PLAN, PLAN_SCHEMA);
    return Collections.unmodifiableMap(topics);
  }
}
