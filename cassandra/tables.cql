-- Tables for the 8 BRs. No keyspace prefix: init.sh runs this file for both plant and plant_b.
--
-- Conventions (details in docs/reference/02-cassandra-data-model.md):
--   * Time series: PRIMARY KEY ((entity_id, day), ts) with ts descending, so "latest N rows" of an
--     entity for a day is a single-partition read. day = date in the plant time zone (PLANT_TZ).
--   * Every table has last_event_ts (latest event time in the row) and write_ts (when Spark wrote it)
--     to measure end-to-end latency = write_ts - last_event_ts.
--   * Spark upserts by primary key, so replaying a micro-batch never creates duplicate rows.

-- Template (TemplateJob, job template_job): per-minute sensor averages per machine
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

-- BR1 Live OEE per line (job br1_oee). planned_seconds is 60 for a complete minute, fewer for the current one;
-- qc_total = 0 means no inspection arrived yet and quality is taken as 1.
CREATE TABLE IF NOT EXISTS oee_by_line (
  line            text,
  day             date,
  minute_ts       timestamp,
  planned_seconds int,
  run_seconds     int,
  bottles_total   bigint,      -- bottles that left the line (LABELER counter)
  bottles_ok      bigint,      -- inspected OK in qc-results
  qc_total        bigint,      -- inspected in qc-results
  availability  double,
  performance   double,
  quality       double,
  oee           double,
  last_event_ts timestamp,
  write_ts      timestamp,
  PRIMARY KEY ((line, day), minute_ts)
) WITH CLUSTERING ORDER BY (minute_ts DESC);

-- Shared alerts (BR2, BR5, BR7). target = line, machine_id or material.
CREATE TABLE IF NOT EXISTS alerts (
  target    text,
  day       date,
  ts        timestamp,   -- event time that triggered the alert
  kind      text,        -- MACHINE_STOP, DEFECT_RATE_HIGH, MATERIAL_SHORTAGE, ...
  br        text,
  severity  text,        -- INFO, WARN, CRITICAL
  message   text,
  value     double,
  threshold double,
  write_ts  timestamp,
  PRIMARY KEY ((target, day), ts, kind)
) WITH CLUSTERING ORDER BY (ts DESC, kind ASC);

-- BR3 Machine health score
CREATE TABLE IF NOT EXISTS machine_health (
  machine_id    text,
  day           date,
  ts            timestamp,  -- start of the 1-minute window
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

-- BR3 baseline, computed once from the seed (Azure PdM)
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

-- Maintenance history for BR4 (loaded from the seed's PdM_maint)
CREATE TABLE IF NOT EXISTS maintenance_log (
  machine_id text,
  maint_ts   timestamp,
  component  text,
  note       text,
  PRIMARY KEY ((machine_id), maint_ts)
) WITH CLUSTERING ORDER BY (maint_ts DESC);

-- BR4 Risk-based repair plan. Latest plan of the day: WHERE day = ? LIMIT 12
CREATE TABLE IF NOT EXISTS repair_plan (
  day              date,
  plan_ts          timestamp,
  rank             int,
  machine_id       text,
  line             text,
  risk             double,
  health_now       double,
  health_slope_24h double,     -- health points per hour
  days_since_maint double,
  next_stop_ts     timestamp,  -- suggested next planned stop
  reason           text,
  write_ts         timestamp,
  PRIMARY KEY ((day), plan_ts, rank)
) WITH CLUSTERING ORDER BY (plan_ts DESC, rank ASC);

-- BR5 Defect rate per line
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

-- BR5 Defective bottles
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

-- BR6 Batch traceability: lookup by batch_id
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

-- BR7 Current inventory per material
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

-- BR8 Consumption forecast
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
-- Bounded audit of changed dashboard snapshots. Business event time remains inside the JSON DTOs.
-- Each partition is one solution (keyspace), section, selected business day and exact filter selection.
CREATE TABLE IF NOT EXISTS dashboard_history (
    section text,
    selected_day date,
    selection text,
    recorded_at timestamp,
    payload text,
    PRIMARY KEY ((section, selected_day, selection), recorded_at)
) WITH CLUSTERING ORDER BY (recorded_at DESC)
  AND default_time_to_live = 604800;
