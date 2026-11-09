# Spark Jobs

**Document version:** 2.3

**Last updated:** 2026-10-29

**Audience:** Every member writing a BR job

Spark jobs are Java 17 classes in the Maven module `spark-jobs` (`spark/`). Each BR is one job class that writes
to one or more Cassandra tables. The same code runs as solution A (continuous streaming) and solution B
(scheduled batch).

## 1. Components

Package `vn.edu.hcmut.plantstream.spark` under `spark/src/main/java/`:

| Class                     | Content                                                                                       |
| ------------------------- | --------------------------------------------------------------------------------------------- |
| `Config`                  | Configuration from environment variables (Kafka, Cassandra, keyspace, run mode, watermark)    |
| `Schemas`                 | Topic names and schemas of the five topics, matching `contracts/`                             |
| `SparkSessions`           | `get()`: SparkSession configured for Cassandra and the plant time zone                        |
| `Streams`                 | `readTopic()`, `startCassandra()`, `startParquet()`, `writeCassandra()`, `awaitAll()`, `dayOf()` |
| `Job`, `Main`             | Job interface and the registry that maps a job name to its class                              |
| `jobs.TemplateJob`        | Template to copy: sensor-readings, 1-minute window per machine, table `sensor_minute`         |
| `jobs.RawToParquet`       | Raw data of the five topics to hourly Parquet                                                 |
| `jobs.JobGroup`           | `group`: the jobs of `GROUP_JOBS` in one Spark application (the demo stack, `make demo`)      |

`spark/submit.sh` runs `spark-submit --class ...Main spark/target/spark-jobs.jar <job>` with the Kafka and Cassandra
connector packages. Spark itself is a `provided` dependency, so the jar only holds our classes.

## 2. Build and Run

Only Docker is needed; Maven runs in a container:

```bash
make build                                   # spark/target/spark-jobs.jar, tools/target/plant-stream-tools.jar
make test                                    # build + unit tests
make up                                      # Kafka, Cassandra, topics and tables
make sample DURATION=120                     # fake sensor-readings until the simulator lands
make job JOB=template_job                    # RUN_MODE=batch by default: drain and exit
make job JOB=template_job RUN_MODE=stream    # continuous, Ctrl+C to stop
make check TABLE=sensor_minute
```

`make sample` and `make job` build first. The first build downloads Spark into the `m2-cache` volume; the first
job run downloads the connectors into the `ivy-cache` volume.

For IDE work, install JDK 17 and Maven 3.9 and run `mvn -B verify` at the root.

## 3. Environment Variables

| Variable           | Default            | Meaning                                                                         |
| ------------------ | ------------------ | ------------------------------------------------------------------------------- |
| `KAFKA_BOOTSTRAP`  | `127.0.0.1:9092`   | `kafka:29092` inside compose                                                    |
| `CASSANDRA_HOST`   | `localhost`        | `cassandra` inside compose                                                      |
| `KEYSPACE`         | `plant`            | `plant` for solution A, `plant_b` for solution B                                |
| `RUN_MODE`         | `stream`           | `stream`: trigger every `TRIGGER_SECONDS`; `batch`: `availableNow`, then exit   |
| `GROUP_JOBS`       | (none)             | Job `group`: comma-separated jobs; stream mode runs them together, batch mode in order |
| `DRIVER_MEMORY`    | `1g`               | Heap of the job's JVM (`spark/submit.sh`); in local mode it also runs the tasks |
| `TRIGGER_SECONDS`  | `5`                | Micro-batch interval of solution A                                              |
| `WATERMARK`        | `30 seconds`       | Maximum accepted lateness                                                       |
| `STARTING_OFFSETS` | `earliest`         | Only used on the first run; later runs resume from the checkpoint               |
| `PLANT_TZ`         | `Asia/Ho_Chi_Minh` | Time zone of the `day` column                                                   |
| `CHECKPOINT_ROOT`  | `./checkpoints`    | Checkpoints live at `<root>/<keyspace>/<job>/<sink>`                            |
| `PARQUET_ROOT`     | `./data/raw`       | Raw Parquet directory                                                           |

`make job` passes `RUN_MODE`, `KEYSPACE` and `TRIGGER_SECONDS` through; it defaults to `RUN_MODE=batch`, for
example `make job JOB=<job> RUN_MODE=stream TRIGGER_SECONDS=1` for a 1-second micro-batch.

`make down` keeps the Kafka log, Cassandra data and checkpoints together, so a restarted stream job resumes from its
offsets. `make clean` deletes all three; never delete only one of them.

## 4. Solutions A and B

```bash
make job JOB=template_job RUN_MODE=stream                    # A: continuous
make job JOB=template_job RUN_MODE=batch KEYSPACE=plant_b    # B: one scheduled run, every 10 minutes
```

Checkpoints are separated by keyspace, so A and B never share offsets. Only the trigger differs; the processing
logic is identical, which keeps the comparison fair.

## 5. Write a Job for a New BR

1. Add the table to `cassandra/tables.cql` following `docs/reference/02-cassandra-data-model.md`; `make up`
   re-applies the CQL (table creation is idempotent).
2. Copy `spark/src/main/java/vn/edu/hcmut/plantstream/spark/jobs/TemplateJob.java` to `Br<N><Name>.java` in the
   same package; set `NAME` (the `make job` name, e.g. `br1_oee`) and `TABLE`.
3. Write `transform()`. The final Dataset contains only table columns; the sink adds `write_ts`.
4. Register the job in `Main.JOBS`.
5. Add a unit test next to `TemplateJobTest`: build a small Dataset with `Schemas.<TOPIC>_SCHEMA`, call
   `transform()` and assert the rows. Batch Datasets accept the same windows and watermarks.
6. For several tables in one job, call `Streams.startCassandra()` per table and pass every query to
   `Streams.awaitAll()`. Batch jobs (hourly plans, loaders) read with `spark.read()` and write with
   `Streams.writeCassandra()`.
7. To join two streams (for example sensor-readings and qc-results for OEE), set a watermark on both sides and
   aggregate each side over the same window before joining, or join inside `foreachBatch`.

## 6. Processing Conventions

- **Event time:** always use the record's `ts`, never processing time.
- **Late data:** call `withWatermark("ts", Config.WATERMARK)` before `groupBy(window(...))`. Records later than the
  watermark are dropped; within it, the window is recomputed and upserted over the old row.
- **Output mode:** `update` for aggregates (a window row is rewritten whenever it changes); `append` to write
  once when the window closes, at the cost of the watermark delay.
- **No duplicates on restart:** the checkpoint stores Kafka offsets. An uncommitted micro-batch is replayed
  after a crash, and Cassandra upserts by primary key, so results are not duplicated.
- **Latency:** keep the window's `max(ts)` as `last_event_ts`; end-to-end latency is
  `write_ts - last_event_ts`.
- **Checkpoint reset:** Spark refuses incompatible state after an aggregation change. Delete
  `checkpoints/<keyspace>/<job>/`; the job re-reads from `STARTING_OFFSETS`.
- **Static tables in a stream join:** collect small Cassandra tables (baselines, master data) into a local
  Dataset first; joining a stream with the Cassandra relation itself triggers the connector's direct join, which
  fails on streaming plans.

## 7. Raw Parquet

`raw_to_parquet` writes the five topics to `data/raw/<topic>/dt=<date>/hour=<hour>/` with every contract field
plus `kafka_ts`, `partition` and `offset`. Read it back in any Spark job:

```java
Dataset<Row> day = spark.read().parquet(Config.PARQUET_ROOT + "/sensor-readings").where("dt = '2026-10-28'");
```

## 8. BR1 Live OEE (`br1_oee`)

`Br1Oee` unions `sensor-readings` and `qc-results` into one stream and aggregates it once per line and 1-minute
window (update mode), writing `oee_by_line`:

| Column            | Definition                                                                              |
| ----------------- | --------------------------------------------------------------------------------------- |
| `planned_seconds` | Seconds with readings in the minute: 60 for a complete minute, fewer for the current one |
| `run_seconds`     | Planned seconds minus the seconds in which any machine of the line is in STOP          |
| `bottles_total`   | Bottles that left the line (LABELER counter) in the minute                              |
| `availability`    | `run_seconds / planned_seconds`                                                         |
| `performance`     | `bottles_total / (RATED_SPEED x run_seconds)`, `RATED_SPEED` 10 bottles/s by default    |
| `quality`         | `bottles_ok / qc_total` from `qc-results`; 1 while `qc_total = 0`                       |
| `oee`             | `availability x performance x quality`                                                  |

`bottle_count` is cumulative, so the bottles of a minute are its last counter minus the last counter before it.
`max - min` inside the window misses the increment between `hh:mm:59` and `hh:mm+1:00`; the job therefore also
places every LABELER reading one second later as the "previous" reading, so the window holds the reading just before
it. A stop costs availability, a silent jam or slow running costs performance.

```bash
make sim SCENARIO=production                          # in another terminal
make job JOB=br1_oee RUN_MODE=stream
make check TABLE=oee_by_line
```

## 9. BR2 Machine Stop Alerts (`br2_stop_alerts`)

`Br2StopAlerts` groups `sensor-readings` by line and keeps one state machine per line with
`flatMapGroupsWithState` (append mode), writing the shared `alerts` table as soon as the micro-batch of the reading
runs:

| `kind`           | Raised when                                                                        | `severity` | `target`   | `value`         |
| ---------------- | ---------------------------------------------------------------------------------- | ---------- | ---------- | --------------- |
| `MACHINE_STOP`   | A machine goes from RUN to STOP                                                    | WARN       | machine_id | -               |
| `MACHINE_RESUME` | It runs again                                                                      | INFO       | machine_id | seconds stopped |
| `LINE_STALL`     | Every machine reports RUN but the LABELER counter is still for more than `STALL_SECONDS` (10) | CRITICAL | line | seconds still |

The state is per line because the line is a series: when one machine stops, the others report RUN with a still
counter, and only the line view knows that this is not a stall. Readings are applied in event-time order and a
reading not newer than the last one of its machine is skipped, so a replayed micro-batch raises nothing twice (and
the upsert by `(target, day, ts, kind)` would absorb it anyway). Alert `ts` is the event time of the reading, so
`write_ts - ts` is the alert latency; run the job with a 1-second trigger for the 5-second target:

```bash
make sim SCENARIO=production                          # in another terminal
make job JOB=br2_stop_alerts RUN_MODE=stream TRIGGER_SECONDS=1
make check TABLE=alerts
```

## 10. Job Catalog

| Job (`make job JOB=`) | Class                | Mode            | Reads                                     | Writes             |
| --------------------- | -------------------- | --------------- | ----------------------------------------- | ------------------ |
| `template_job`        | `TemplateJob`        | stream or batch | `sensor-readings`                         | `sensor_minute`    |
| `raw_to_parquet`      | `RawToParquet`       | stream or batch | the five topics                           | `data/raw/<topic>` |
| `br3_baseline`        | `Br3Baseline`        | batch only      | `SEED_PATH` or `data/raw/sensor-readings` | `machine_baseline` |
| `br3_machine_health`  | `Br3MachineHealth`   | stream or batch | `sensor-readings`, `machine_baseline`     | `machine_health`   |
| `br4_maintenance_log` | `Br4MaintenanceLog`  | batch only      | `MAINT_PATH` (CSV or Parquet)             | `maintenance_log`  |
| `br4_repair_plan`     | `Br4RepairPlan`      | batch, hourly   | `machine_health` (24 h), `maintenance_log` | `repair_plan`     |
| `br5_defects`         | `Br5Defects`        | stream or batch | `qc-results` | `defect_rate`, `defective_bottles`, `alerts` |
| `br6_batch_trace`     | `Br6BatchTrace`     | stream or batch | `mes-batches`, `qc-results`, `sensor-readings` | `batch_trace` |
| `gold_daily`          | `GoldDaily`          | batch, daily    | `data/raw/<topic>` (Bronze)               | `data/gold/<table>` |

BR3 from scratch, with a degrading machine to see the health fall:

```bash
make up
make sample DURATION=120                                   # normal behavior
make job JOB=raw_to_parquet
make job JOB=br3_baseline                                  # or add SEED_PATH=data/seed/seed.parquet once the seed exists
make sample DURATION=150 SAMPLE_ARGS="--degrade L1-CAPPER"
make job JOB=br3_machine_health                            # HEALTH_K=<k> changes the slope of the score (default 10)
make check TABLE=machine_health
```

`br3_baseline` runs once per keyspace (add `KEYSPACE=plant_b` for solution B). `br3_machine_health` reads the
baseline at start; restart it after rebuilding the baseline.

BR4 on top of BR3 data:

```bash
make job JOB=br4_maintenance_log MAINT_PATH=data/seed/maintenance.csv   # machine_id,maint_ts,component,note
make job JOB=br4_repair_plan                                             # hourly in the demo stack (#1)
make check TABLE=repair_plan
```

`risk = 0.5 x (100 - health_now) / 100 + 0.3 x min(1, max(0, -slope) / SLOPE_FULL) + 0.2 x min(1, days_since_maint /
MAINT_FULL_DAYS)`, with the maintenance term at 0.5 when a machine has no record. Machines with `risk >= RISK_STOP`
get the next shift change (06:00, 14:00, 22:00 plant time) as `next_stop_ts`. Defaults: `SLOPE_FULL=10` points per
hour, `MAINT_FULL_DAYS=90`, `RISK_STOP=0.4`.

The slope is meant for 24 hours of history. With only minutes of data, sampling noise gives slopes of 10-20 points
per hour and pushes normal machines over the threshold; for short demos run with `SLOPE_FULL=50`.

## 11. BR5 Defective Bottles

The Java job `Br5Defects` reads `qc-results` and writes one-minute per-line counts, rates and counts by defect
type to `defect_rate`, individual failed inspections to `defective_bottles`, and `DEFECT_RATE_HIGH` rows to `alerts`
when the current rate is **greater than** `DEFECT_RATE_THRESHOLD` (default 0.05). All three tables already exist
in `cassandra/tables.cql`. A rate exactly equal to the threshold does not produce an alert.

```bash
make up
make sim SCENARIO=demo # run in another terminal; the Java quality generator publishes qc-results
make job JOB=br5_defects RUN_MODE=stream
# In another terminal, after QC records have arrived:
make check TABLE=defect_rate
make check TABLE=defective_bottles
make check TABLE=alerts
```

For a run that drains available events and exits, use `make job JOB=br5_defects RUN_MODE=batch` instead.
`make sample` only publishes `sensor-readings` and cannot exercise BR5. Run Java unit tests with
`docker compose -f docker-compose.dev.yml run --rm maven -pl spark -am test`.
The QA page and its screenshot depend on the app skeleton (issue #22) and are not supplied by this Spark job.

## 12. BR6 Completed Batch Trace (`br6_batch_trace`)

The Java job `Br6BatchTrace` listens to completed `mes-batches` events. For each completed
MES micro-batch it reads bounded `qc-results` and `sensor-readings` snapshots, joins by
batch ID, line and the half-open `[start_ts, end_ts)` interval, then upserts `batch_trace`.
Lots, total/defective inspected bottles, signal averages and the machine with highest
mean vibration are stored per batch. The simulator flushes preceding QC and sensor
events before publishing the MES close. Late arrivals after that close do not by
themselves trigger a recomputation. Bounded snapshots still scan Kafka retention on
each completion; use a persisted indexed source for high-volume benchmarks.

```bash
make up
make sim SCENARIO=demo # in another terminal; run beyond the first batch boundary
make job JOB=br6_batch_trace RUN_MODE=batch
make check TABLE=batch_trace
```

`make demo` only runs `template_job`; it does not launch BR6.

## 13. Gold Layer

`gold_daily` turns the raw Parquet (Bronze) into a daily star schema under `data/gold/` (Parquet). Dimensions are
rewritten on every run; facts are partitioned by `date`, and a run replaces only the dates in its range, so
re-running is safe.

```mermaid
erDiagram
  dim_date ||--o{ fact_machine_daily : date
  dim_date ||--o{ fact_line_daily : date
  dim_date ||--o{ fact_material_daily : date
  dim_machine ||--o{ fact_machine_daily : machine_id
  dim_material ||--o{ fact_material_daily : material
  dim_machine { string machine_id string line string machine_type double rated_line_speed }
  dim_material { string material int lead_time_days double reorder_point }
  dim_date { date date string weekday int week boolean is_weekend }
  fact_machine_daily { date date string machine_id long readings long run_seconds long stops long bottles double vibration_avg }
  fact_line_daily { date date string line double run_share long bottles_total long bottles_ok double defect_rate }
  fact_material_daily { date date string material double on_hand_start double received double on_hand_end double consumed }
```

```bash
make job JOB=gold_daily                                         # all dates in data/raw
make job JOB=gold_daily GOLD_FROM=2026-10-29 GOLD_TO=2026-10-29  # rebuild one day
```

Bottles per machine are the sum of counter increases; quality columns of `fact_line_daily` stay empty until
`qc-results` arrives (#15). Material consumption balances the `erp-inventory` snapshots:
`consumed = on_hand_start + received - on_hand_end`, where `on_hand_start` is the first snapshot's stock before its
receipt. BR8 (#26) reads `fact_material_daily`.

## Java supply jobs (BR7/BR8)

`material_shortage` and `material_forecast` are registered in the shared Java
entry point. Both read inventory, plan and LABELER counter events; independent
per-keyspace Java offsets and a bounded durable journal support replay. The
BR7/BR8 scope, assumptions and run/check commands are in `app/README.md` and
`spark/jobs/material_shortage.README.md`, `material_forecast.README.md`.
