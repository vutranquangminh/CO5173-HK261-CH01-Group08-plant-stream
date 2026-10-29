# Spark Jobs

**Document version:** 2.2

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
| `TRIGGER_SECONDS`  | `5`                | Micro-batch interval of solution A                                              |
| `WATERMARK`        | `30 seconds`       | Maximum accepted lateness                                                       |
| `STARTING_OFFSETS` | `earliest`         | Only used on the first run; later runs resume from the checkpoint               |
| `PLANT_TZ`         | `Asia/Ho_Chi_Minh` | Time zone of the `day` column                                                   |
| `CHECKPOINT_ROOT`  | `./checkpoints`    | Checkpoints live at `<root>/<keyspace>/<job>/<sink>`                            |
| `PARQUET_ROOT`     | `./data/raw`       | Raw Parquet directory                                                           |

`make job` passes `RUN_MODE` and `KEYSPACE` through; it defaults to `RUN_MODE=batch`.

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

## 8. Job Catalog

| Job (`make job JOB=`) | Class                | Mode            | Reads                                     | Writes             |
| --------------------- | -------------------- | --------------- | ----------------------------------------- | ------------------ |
| `template_job`        | `TemplateJob`        | stream or batch | `sensor-readings`                         | `sensor_minute`    |
| `raw_to_parquet`      | `RawToParquet`       | stream or batch | the five topics                           | `data/raw/<topic>` |
| `br3_baseline`        | `Br3Baseline`        | batch only      | `SEED_PATH` or `data/raw/sensor-readings` | `machine_baseline` |
| `br3_machine_health`  | `Br3MachineHealth`   | stream or batch | `sensor-readings`, `machine_baseline`     | `machine_health`   |
| `br4_maintenance_log` | `Br4MaintenanceLog`  | batch only      | `MAINT_PATH` (CSV or Parquet)             | `maintenance_log`  |
| `br4_repair_plan`     | `Br4RepairPlan`      | batch, hourly   | `machine_health` (24 h), `maintenance_log` | `repair_plan`     |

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
