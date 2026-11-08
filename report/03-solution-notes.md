# Section 3 Notes: Data Engineering Solution

**Document version:** 1.0

**Last updated:** 2026-10-29

**Audience:** @vutranquangminh writing section 3 (#14); @banhca02 writing the solution B subsection (#21)

Material for drafting section 3: outline, figures, worked examples and measured numbers. These are notes, not
report text; the section is written by its owner (syllabus academic integrity policy, `docs/reference/03-ai-usage.md`).

## 1. Outline Against the Rubric

Technology content is 4/10 of the report and needs **more than 3 illustrative examples**; the syllabus assesses
L.O.1.1 (conceptual, logical, physical design), L.O.1.2 (relational to non-relational models) and L.O.2.2 (data
warehouse design) through the mini-project.

| Subsection                          | Content                                                           | Material below |
| ----------------------------------- | ----------------------------------------------------------------- | -------------- |
| 3.1 Architecture                    | Components, data flow, why each technology                        | 2              |
| 3.2 Changes since the presentation  | What was dropped or replaced, and why                             | 3              |
| 3.3 Database design                 | Conceptual ERD, query-driven logical model, physical CQL          | 4              |
| 3.4 Data warehouse                  | Bronze to Gold, star schema, grain                                | 5              |
| 3.5 Worked examples (at least 4)    | Partitioning, window query, table design, checkpoints and late data | 6            |
| 3.6 Solution B (by @banhca02)       | Same code, `availableNow` every 10 minutes, keyspace `plant_b`    | 3, 7           |

## 2. Architecture

- Figure: the data flow diagram of `docs/reference/00-architecture.md` (simulator, Kafka, Spark A and B, Cassandra,
  Parquet Bronze and Gold, Spring Boot app).
- Why each technology:
  - **Kafka**: durable, replayable log; one topic per data type; key `machine_id` keeps per-machine order; many
    consumers (A, B, raw Parquet) read the same stream independently.
  - **Spark Structured Streaming**: event-time windows, watermarks and checkpoints; one code base runs as stream
    (A) or as scheduled batch with `availableNow` (B), which makes the comparison fair.
  - **Cassandra**: write-heavy time series with predictable reads per partition; tables shaped by the app's
    queries; idempotent upserts make replays safe.
  - **Parquet**: columnar files for history and the Gold star schema, without adding a lakehouse system.
  - **Spring Boot**: the web app for four user groups (section 4 explains the switch from Streamlit).

## 3. Changes Since the Presentation

| Presentation (slides 10-17)        | Project                                          | Reason                                                     |
| ---------------------------------- | ------------------------------------------------ | ---------------------------------------------------------- |
| MQTT broker at the machines        | Simulator writes to Kafka directly               | MQTT is the plant edge layer; it adds no data engineering step to the demo |
| Flink + Spark                      | Spark only                                       | One engine for both solutions; same code for A and B       |
| Delta Lake lakehouse (Bronze/Silver/Gold) | Parquet Bronze and Gold                    | Same layering, no extra system to operate                  |
| Solution B: Hive hourly batch (~1 h) | Same Spark code, `availableNow` every 10 min, keyspace `plant_b` | Fair comparison: only the trigger differs |
| Python stack (team plan)           | Java 17 for Spark jobs, simulator and app        | One language for the team; Spring Boot app                 |

## 4. Database Design

### 4.1 Conceptual model

```mermaid
erDiagram
  LINE ||--|{ MACHINE : has
  LINE ||--o{ SHIFT_PLAN : "is planned in"
  LINE ||--o{ BATCH : produces
  BATCH }o--|{ MATERIAL_LOT : consumes
  MATERIAL ||--o{ MATERIAL_LOT : "delivered as"
  BATCH ||--o{ BOTTLE : contains
  MACHINE ||--o{ SENSOR_READING : emits
  MACHINE ||--o{ MAINTENANCE : receives
  BOTTLE ||--|| QC_RESULT : "checked by"
```

### 4.2 Logical model: one table per query

| App query (page)                                          | Table               | Partition key        | Clustering           |
| --------------------------------------------------------- | ------------------- | -------------------- | -------------------- |
| Q1 OEE of a line for the last 60 minutes (Production)     | `oee_by_line`       | `(line, day)`        | `minute_ts DESC`     |
| Q2 Latest alerts of a line, machine or material           | `alerts`            | `(target, day)`      | `ts DESC, kind`      |
| Q3 Health trend of a machine over 24 hours (Maintenance)  | `machine_health`    | `(machine_id, day)`  | `ts DESC`            |
| Q4 Latest repair plan of the day (Maintenance)            | `repair_plan`       | `(day)`              | `plan_ts DESC, rank` |
| Q5 Defect rate of a line per minute (QA)                  | `defect_rate`       | `(line, day)`        | `minute_ts DESC`     |
| Q6 Trace one batch (QA)                                   | `batch_trace`       | `(batch_id)`         | none                 |
| Q7 Stock and hours left per material (Supply)             | `inventory_now`     | `(material)`         | none                 |
| Q8 Forecast of a material (Supply)                        | `material_forecast` | `(material)`         | `forecast_date`      |

Draw these as Chebotko diagrams (query arrows into tables); source: `cassandra/tables.cql`.

### 4.3 Physical design

- One partition = one entity and one day: 1440 rows at one row per minute, bounded size.
- `day` in `Asia/Ho_Chi_Minh` so a plant day maps to one partition; a 24-hour trend reads two partitions.
- `IF NOT EXISTS` CQL applied to `plant` and `plant_b`; RF 1 in dev (SimpleStrategy), RF 3 with
  NetworkTopologyStrategy in production.
- Relational vs non-relational (L.O.1.2): the ERD above is the relational view; Cassandra denormalizes it into
  query tables (e.g. `batch_trace` copies lots and machine conditions into one row).

## 5. Data Warehouse (Gold Layer)

- Star schema diagram: `docs/reference/01-spark-jobs.md`, section 9.
- Grain: one row per machine per day, per line per day, per material per day.
- Facts: `fact_machine_daily` (run seconds, stops, bottles, sensor averages), `fact_line_daily` (run share,
  bottles, defects), `fact_material_daily` (stock balance, consumption). Dimensions: machine, material, date.
- Rebuild: `make job JOB=gold_daily GOLD_FROM=... GOLD_TO=...` replaces only those dates (idempotent).
- Consumers: BR8 forecast (#26), correctness checks (#7).

## 6. Worked Examples

### E1. Topic and partition design keyed by `machine_id`

- `tools/create_topics.sh`: `sensor-readings` with 12 partitions; the producer keys every record by `machine_id`.
- Point: per-machine order is guaranteed inside a partition, so RUN to STOP transitions (BR2) and counter deltas
  are computed in order; 12 partitions allow up to 12 parallel Spark tasks.

### E2. Window query (per-minute aggregate; OEE once #5 lands)

```java
sensor.withWatermark("ts", "30 seconds")
    .groupBy(col("machine_id"), col("line"), window(col("ts"), "1 minute"))
    .agg(sum(when(col("state").equalTo("RUN"), 1).otherwise(0)).alias("run_seconds"), ...)
```

- From `TemplateJob`; OEE uses the same window per line: A = run seconds / 60, P = bottles / (10 x run seconds),
  Q = OK / total from `qc-results`. Replace with the BR1 code when #5 merges.

### E3. Query-first table: `machine_health`

```sql
CREATE TABLE machine_health (
  machine_id text, day date, ts timestamp, line text, health double,
  z_vibration double, z_temp double, z_current double, z_max double,
  last_event_ts timestamp, write_ts timestamp,
  PRIMARY KEY ((machine_id, day), ts)
) WITH CLUSTERING ORDER BY (ts DESC);
```

- Q3 reads one or two partitions and gets the newest rows first, no sorting or secondary index.

### E4. Checkpoints and late data

- Watermark 30 s: a reading up to 30 s late updates its window; later ones are dropped.
- Output mode `update` + Cassandra upsert by primary key + Kafka offsets in the checkpoint: a crash replays the
  last micro-batch without duplicating rows (to be measured by the restart test of #7).

### E5 (optional). A pitfall found while building BR3

- Joining a stream with a Cassandra table directly triggers the connector's "direct join", which fails on
  streaming plans; the baseline (12 rows) is collected into a local Dataset first.

## 7. Measured Numbers to Cite

| Measure                                              | Value                       | Source            |
| ---------------------------------------------------- | --------------------------- | ----------------- |
| Template job, stream: `write_ts - last_event_ts`     | 0.3-0.5 s                   | PR #45            |
| BR3 health, stream: latency                          | 0.9-1.0 s                   | PR #46            |
| BR3 health of a degrading machine over 3 minutes     | 96 -> 90 -> 64 -> 52        | PR #46            |
| BR4 risk of the degrading machine                    | 0.64, rank 1                | PR #47            |
| Unit tests                                           | 9 passing                   | PR #50            |
| Solution B latency, throughput at 12/48/120 machines | to come                     | #19, #20          |
