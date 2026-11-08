# Cassandra Data Model

**Document version:** 1.1

**Last updated:** 2026-10-29

**Audience:** Every member adding or reading a Cassandra table

Cassandra stores the result of every BR for the web app. Tables are designed from the app's queries, not
from the entities.

## 1. Keyspaces

| Keyspace  | Used by                                                                |
| --------- | ---------------------------------------------------------------------- |
| `plant`   | Solution A (continuous streaming); the web app reads it by default      |
| `plant_b` | Solution B (scheduled batch), same tables for the comparison           |

`cassandra/keyspaces.cql` creates the keyspaces, `cassandra/tables.cql` creates the tables without a keyspace
prefix, and `cassandra/init.sh` applies both to `plant` and `plant_b`. Every statement uses `IF NOT EXISTS`, so
re-running is safe.

## 2. Query-First Design

Cassandra has no joins and filters efficiently only by key, so each table serves one app query. Start from the
question the screen answers, then choose the partition key and the clustering key.

### 2.1 Time series: `((entity_id, day), ts)`

- The partition key combines `entity_id` with `day` so a partition never grows without bound (one machine, one
  day: 1440 rows at one row per minute).
- Clustering `ts DESC` returns the newest rows first without sorting.
- `day` is the date in the plant time zone (`PLANT_TZ`, default `Asia/Ho_Chi_Minh`). Spark computes it with
  `Streams.dayOf()`; the app computes it in the same time zone.

The Production page reads the last 60 minutes of OEE for line L1:

```sql
SELECT minute_ts, oee, availability, performance, quality
FROM oee_by_line WHERE line = 'L1' AND day = '2026-10-28' LIMIT 60;
```

A 24-hour trend that spans two days reads two partitions (today and yesterday) and merges them in the app.

### 2.2 Lookup tables: one partition key

`batch_trace (batch_id)`, `inventory_now (material)` and `machine_baseline (machine_id)` hold the latest state of
one entity per row; Spark upserts overwrite it.

## 3. Required Columns

| Column          | Meaning                                                           |
| --------------- | ----------------------------------------------------------------- |
| `last_event_ts` | Latest event time contributing to the row (time series tables)   |
| `write_ts`      | When Spark wrote the row, added by `Streams.writeCassandra()`           |

End-to-end latency of a row is `write_ts - last_event_ts`; the performance benchmark reports p50 and p95 per
table.

## 4. Tables

| Table               | Primary key                      | BR            | App query                                             |
| ------------------- | -------------------------------- | ------------- | ----------------------------------------------------- |
| `sensor_minute`     | `((machine_id, day), minute_ts)` | template      | Per-minute sensor chart of one machine                |
| `oee_by_line`       | `((line, day), minute_ts)`       | BR1           | OEE gauge and 60-minute chart of one line             |
| `alerts`            | `((target, day), ts, kind)`      | BR2, BR5, BR7 | Latest alerts of a line, machine or material          |
| `machine_health`    | `((machine_id, day), ts)`        | BR3           | Current health and 24-hour trend of one machine       |
| `machine_baseline`  | `(machine_id)`                   | BR3           | Mean and standard deviation from the seed for z-scores |
| `maintenance_log`   | `((machine_id), maint_ts)`       | BR4           | Last maintenance of one machine                       |
| `repair_plan`       | `((day), plan_ts, rank)`         | BR4           | Latest plan of the day, ordered by rank               |
| `defect_rate`       | `((line, day), minute_ts)`       | BR5           | Per-minute defect rate chart of one line              |
| `defective_bottles` | `((line, day), ts, bottle_id)`   | BR5           | Latest defective bottles of one line                  |
| `batch_trace`       | `(batch_id)`                     | BR6           | Lookup of one batch                                   |
| `inventory_now`     | `(material)`                     | BR7           | Stock on hand, 8-hour demand, hours left              |
| `material_forecast` | `((material), forecast_date)`    | BR8           | 3-day forecast and reorder date                       |

Two keys differ from the original plan:

- `alerts` adds `kind` to the clustering key so two alerts at the same timestamp do not overwrite each other.
- `repair_plan` is partitioned by `day` instead of `plan_ts`, so the latest plan is readable without knowing
  `plan_ts` in advance:

```sql
SELECT * FROM repair_plan WHERE day = '2026-10-28' LIMIT 12;   -- plan_ts DESC, rank ASC
```

## 5. Changing a Table

The BR owner changes their table in `cassandra/tables.cql` through a PR labelled `area: contract`. Cassandra
cannot alter a primary key: `DROP TABLE`, re-create it, and delete the checkpoint of the job that writes it.
