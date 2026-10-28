-- Bảng cho 8 BR. Không ghi tên keyspace: init.sh chạy file này cho cả plant và plant_b.
--
-- Quy ước (chi tiết trong docs/cassandra-conventions.md):
--   * Chuỗi thời gian: PRIMARY KEY ((entity_id, day), ts) với ts giảm dần, để đọc "N dòng mới nhất"
--     của một entity trong một ngày bằng một partition. day = ngày theo giờ nhà máy (PLANT_TZ).
--   * Mọi bảng có last_event_ts (event time mới nhất góp vào dòng) và write_ts (lúc Spark ghi)
--     để đo độ trễ end-to-end = write_ts - last_event_ts.
--   * Spark ghi kiểu upsert theo khóa chính, nên chạy lại một micro-batch không sinh dòng trùng.

-- Khung mẫu (spark/jobs/template_job.py): trung bình cảm biến theo phút cho từng máy
CREATE TABLE IF NOT EXISTS sensor_minute (
  machine_id    text,
  day           date,
  minute_ts     timestamp,
  line          text,
  samples       int,
  run_seconds   int,
  bottles       bigint,
  vibration_avg double,
  temp_avg      double,
  pressure_avg  double,
  current_avg   double,
  last_event_ts timestamp,
  write_ts      timestamp,
  PRIMARY KEY ((machine_id, day), minute_ts)
) WITH CLUSTERING ORDER BY (minute_ts DESC);

-- BR1 Live OEE theo line (TV1)
CREATE TABLE IF NOT EXISTS oee_by_line (
  line          text,
  day           date,
  minute_ts     timestamp,
  run_seconds   int,
  bottles_total bigint,
  bottles_ok    bigint,
  availability  double,
  performance   double,
  quality       double,
  oee           double,
  last_event_ts timestamp,
  write_ts      timestamp,
  PRIMARY KEY ((line, day), minute_ts)
) WITH CLUSTERING ORDER BY (minute_ts DESC);

-- Cảnh báo dùng chung (BR2, BR5, BR7). target = line, machine_id hoặc material.
CREATE TABLE IF NOT EXISTS alerts (
  target    text,
  day       date,
  ts        timestamp,   -- event time gây ra cảnh báo
  kind      text,        -- MACHINE_STOP, DEFECT_RATE_HIGH, MATERIAL_SHORTAGE, ...
  br        text,
  severity  text,        -- INFO, WARN, CRITICAL
  message   text,
  value     double,
  threshold double,
  write_ts  timestamp,
  PRIMARY KEY ((target, day), ts, kind)
) WITH CLUSTERING ORDER BY (ts DESC, kind ASC);

-- BR3 Health score theo máy (TV2)
CREATE TABLE IF NOT EXISTS machine_health (
  machine_id    text,
  day           date,
  ts            timestamp,  -- đầu cửa sổ 1 phút
  line          text,
  health        double,     -- 0..100
  z_vibration   double,
  z_temp        double,
  z_current     double,
  z_max         double,
  last_event_ts timestamp,
  write_ts      timestamp,
  PRIMARY KEY ((machine_id, day), ts)
) WITH CLUSTERING ORDER BY (ts DESC);

-- Baseline cho BR3, tính một lần từ seed (Azure PdM)
CREATE TABLE IF NOT EXISTS machine_baseline (
  machine_id     text PRIMARY KEY,
  line           text,
  vibration_mean double,
  vibration_std  double,
  temp_mean      double,
  temp_std       double,
  current_mean   double,
  current_std    double,
  source         text
);

-- Lịch sử bảo trì cho BR4 (nạp từ PdM_maint của seed)
CREATE TABLE IF NOT EXISTS maintenance_log (
  machine_id text,
  maint_ts   timestamp,
  component  text,
  note       text,
  PRIMARY KEY ((machine_id), maint_ts)
) WITH CLUSTERING ORDER BY (maint_ts DESC);

-- BR4 Kế hoạch sửa theo rủi ro (TV2). Đọc kế hoạch mới nhất trong ngày: WHERE day = ? LIMIT 12
CREATE TABLE IF NOT EXISTS repair_plan (
  day              date,
  plan_ts          timestamp,
  rank             int,
  machine_id       text,
  line             text,
  risk             double,
  health_now       double,
  health_slope_24h double,     -- điểm health thay đổi mỗi giờ
  days_since_maint double,
  next_stop_ts     timestamp,  -- lần dừng kế hoạch đề xuất
  reason           text,
  write_ts         timestamp,
  PRIMARY KEY ((day), plan_ts, rank)
) WITH CLUSTERING ORDER BY (plan_ts DESC, rank ASC);

-- BR5 Tỷ lệ chai lỗi theo line (TV3)
CREATE TABLE IF NOT EXISTS defect_rate (
  line            text,
  day             date,
  minute_ts       timestamp,
  total           bigint,
  defects         bigint,
  defect_rate     double,
  defects_by_type map<text, int>,
  last_event_ts   timestamp,
  write_ts        timestamp,
  PRIMARY KEY ((line, day), minute_ts)
) WITH CLUSTERING ORDER BY (minute_ts DESC);

-- BR5 Danh sách chai lỗi (TV3)
CREATE TABLE IF NOT EXISTS defective_bottles (
  line      text,
  day       date,
  ts        timestamp,
  bottle_id text,
  batch_id  text,
  result    text,
  score     double,
  write_ts  timestamp,
  PRIMARY KEY ((line, day), ts, bottle_id)
) WITH CLUSTERING ORDER BY (ts DESC, bottle_id ASC);

-- BR6 Truy vết lô (TV3): tra theo batch_id
CREATE TABLE IF NOT EXISTS batch_trace (
  batch_id      text PRIMARY KEY,
  line          text,
  product       text,
  start_ts      timestamp,
  end_ts        timestamp,
  lots          map<text, text>,   -- material -> lot_id
  bottles_total bigint,
  defects       bigint,
  defect_rate   double,
  vibration_avg double,
  temp_avg      double,
  pressure_avg  double,
  current_avg   double,
  worst_machine text,
  write_ts      timestamp
);

-- BR7 Tồn kho hiện tại theo nguyên liệu (TV4)
CREATE TABLE IF NOT EXISTS inventory_now (
  material         text PRIMARY KEY,
  qty_on_hand      double,
  consumed_last_min double,
  demand_next_8h   double,
  hours_left       double,
  reorder_point    double,
  lead_time_days   int,
  last_event_ts    timestamp,
  write_ts         timestamp
);

-- BR8 Dự báo tiêu thụ (TV4)
CREATE TABLE IF NOT EXISTS material_forecast (
  material       text,
  forecast_date  date,
  forecast_qty   double,
  ma7_daily      double,
  qty_on_hand    double,
  reorder_date   date,
  lead_time_days int,
  generated_ts   timestamp,
  write_ts       timestamp,
  PRIMARY KEY ((material), forecast_date)
) WITH CLUSTERING ORDER BY (forecast_date ASC);
