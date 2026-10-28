# Cassandra conventions

## Keyspaces

| Keyspace | Used by |
|---|---|
| `plant` | Solution A (continuous streaming); the Streamlit app reads it by default |
| `plant_b` | Solution B (scheduled batch), same tables for comparison |

`cassandra/keyspaces.cql` creates the keyspaces, `cassandra/tables.cql` creates the tables (without a
keyspace prefix), and `cassandra/init.sh` runs both for `plant` and `plant_b`. Every statement uses
`IF NOT EXISTS`, so re-running is safe.

## Query-first design

Cassandra has no joins and only filters efficiently by key, so each table serves exactly one query of
the app. Start from the question the screen answers, then pick the partition key and clustering key.

### Time series: `((entity_id, day), ts)`

- The partition key combines `entity_id` with `day` so a partition never grows unbounded (one machine,
  one day: 1440 rows at one row per minute).
- Clustering `ts DESC` returns the newest rows first without sorting.
- `day` is the date in the plant time zone (`PLANT_TZ`, default `Asia/Ho_Chi_Minh`). Spark computes it
  with `day_of()`; the app must compute `day` in the same time zone.

Example: the Production page reads the last 60 minutes of OEE for line L1:

```sql
SELECT minute_ts, oee, availability, performance, quality
FROM oee_by_line WHERE line = 'L1' AND day = '2026-10-28' LIMIT 60;
```

A 24-hour trend spanning two days queries two partitions (today and yesterday) and merges them in the app.

### Lookup tables: a single partition key

`batch_trace (batch_id)`, `inventory_now (material)`, `machine_baseline (machine_id)`: each row is the
latest state of one entity, overwritten by Spark upserts.

## Required columns

| Column | Meaning |
|---|---|
| `last_event_ts` | Latest event time contributing to the row (time series tables) |
| `write_ts` | When Spark wrote the row, added by `cassandra_writer()` |

End-to-end latency of a row = `write_ts - last_event_ts`; the performance benchmark computes p50 and p95
per table.

## Tables

| Table | Primary key | BR | App query |
|---|---|---|---|
| `sensor_minute` | `((machine_id, day), minute_ts)` | template | Per-minute sensor chart of one machine |
| `oee_by_line` | `((line, day), minute_ts)` | BR1 | OEE gauge and 60-minute chart of one line |
| `alerts` | `((target, day), ts, kind)` | BR2, BR5, BR7 | Latest alerts of a line, machine or material |
| `machine_health` | `((machine_id, day), ts)` | BR3 | Current health and 24-hour trend of one machine |
| `machine_baseline` | `(machine_id)` | BR3 | Mean and standard deviation from the seed for z-scores |
| `maintenance_log` | `((machine_id), maint_ts)` | BR4 | Last maintenance of one machine |
| `repair_plan` | `((day), plan_ts, rank)` | BR4 | Latest plan of the day, ordered by rank |
| `defect_rate` | `((line, day), minute_ts)` | BR5 | Per-minute defect rate chart of one line |
| `defective_bottles` | `((line, day), ts, bottle_id)` | BR5 | Latest defective bottles of one line |
| `batch_trace` | `(batch_id)` | BR6 | Lookup of one batch by batch_id |
| `inventory_now` | `(material)` | BR7 | Stock on hand, 8-hour demand, hours left |
| `material_forecast` | `((material), forecast_date)` | BR8 | 3-day forecast and reorder date |

`repair_plan` is partitioned by `day` instead of `plan_ts` so the latest plan can be read without knowing
`plan_ts` in advance:

```sql
SELECT * FROM repair_plan WHERE day = '2026-10-28' LIMIT 12;   -- plan_ts DESC, rank ASC
```

## Changing a table

The BR owner changes their table in `cassandra/tables.cql` through a PR. Changing a primary key requires
`DROP TABLE` and re-creating it (Cassandra cannot alter primary keys); also delete the checkpoint of the
job that writes it.
