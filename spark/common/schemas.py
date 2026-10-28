"""Schema JSON của năm topic Kafka, phải khớp contract do TV1 giữ.

ts là event time dạng ISO-8601 có múi giờ, ví dụ "2026-10-28T09:15:02.123+07:00".
Mọi bản ghi có seq_no tăng dần theo từng producer để đo mất và trùng.
Đổi contract thì sửa file này trong cùng PR.
"""
from pyspark.sql.types import (
    ArrayType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

SENSOR = "sensor-readings"
QC = "qc-results"
MES = "mes-batches"
ERP = "erp-inventory"
PLAN = "production-plan"

SENSOR_SCHEMA = StructType([
    StructField("ts", TimestampType()),
    StructField("line", StringType()),
    StructField("machine_id", StringType()),
    StructField("seq_no", LongType()),
    StructField("state", StringType()),          # RUN | STOP
    StructField("bottle_count", LongType()),     # bộ đếm cộng dồn của máy
    StructField("vibration", DoubleType()),
    StructField("temp", DoubleType()),
    StructField("pressure", DoubleType()),
    StructField("current", DoubleType()),
])

QC_SCHEMA = StructType([
    StructField("ts", TimestampType()),
    StructField("line", StringType()),
    StructField("seq_no", LongType()),
    StructField("bottle_id", StringType()),
    StructField("batch_id", StringType()),
    StructField("result", StringType()),         # OK hoặc mã lỗi
    StructField("score", DoubleType()),
])

MES_SCHEMA = StructType([
    StructField("ts", TimestampType()),
    StructField("seq_no", LongType()),
    StructField("batch_id", StringType()),
    StructField("line", StringType()),
    StructField("product", StringType()),
    StructField("start_ts", TimestampType()),
    StructField("end_ts", TimestampType()),      # null khi lô chưa kết thúc
    StructField("lots", ArrayType(StructType([
        StructField("material", StringType()),
        StructField("lot_id", StringType()),
    ]))),
])

ERP_SCHEMA = StructType([
    StructField("ts", TimestampType()),
    StructField("seq_no", LongType()),
    StructField("material", StringType()),
    StructField("qty_received", DoubleType()),
    StructField("qty_on_hand", DoubleType()),
    StructField("reorder_point", DoubleType()),
    StructField("lead_time_days", IntegerType()),
])

PLAN_SCHEMA = StructType([
    StructField("ts", TimestampType()),
    StructField("seq_no", LongType()),
    StructField("shift_date", StringType()),     # yyyy-MM-dd
    StructField("shift", StringType()),          # A | B | C
    StructField("line", StringType()),
    StructField("product", StringType()),
    StructField("target_bottles", IntegerType()),
])

TOPIC_SCHEMAS = {
    SENSOR: SENSOR_SCHEMA,
    QC: QC_SCHEMA,
    MES: MES_SCHEMA,
    ERP: ERP_SCHEMA,
    PLAN: PLAN_SCHEMA,
}
