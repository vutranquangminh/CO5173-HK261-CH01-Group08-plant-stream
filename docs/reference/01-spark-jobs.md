# Spark Jobs

**Document version:** 1.0

**Last updated:** 2026-10-29

**Audience:** Every member writing a BR job

Every job uses the shared framework in `spark/common/`. Each BR is one file in `spark/jobs/` that writes to one
or more Cassandra tables. The same code runs as solution A (continuous streaming) and solution B (scheduled
batch).

## 1. Components

| File                           | Content                                                                                       |
| ------------------------------ | --------------------------------------------------------------------------------------------- |
| `spark/common/config.py`       | Configuration from environment variables (Kafka, Cassandra, keyspace, run mode, watermark)    |
| `spark/common/schemas.py`      | Topic names and JSON schemas of the five topics, matching `contracts/`                        |
| `spark/common/session.py`      | `get_spark()`: SparkSession configured for Cassandra and the plant time zone                  |
| `spark/common/streaming.py`    | `read_topic()`, `start_cassandra()`, `start_parquet()`, `await_all()`, `day_of()`             |
| `spark/jobs/template_job.py`   | Template to copy: sensor-readings, 1-minute window per machine, table `sensor_minute`         |
| `spark/jobs/raw_to_parquet.py` | Raw data of the five topics to hourly Parquet                                                 |
| `spark/submit.sh`              | Calls `spark-submit` with the Kafka and Cassandra connector packages                          |

## 2. Run a Job

Only Docker is needed:

```bash
make up                                      # Kafka, Cassandra, topics and tables
make sample DURATION=120                     # fake sensor-readings until the simulator lands
make job JOB=template_job                    # RUN_MODE=batch by default: drain and exit
make job JOB=template_job RUN_MODE=stream    # continuous, Ctrl+C to stop
make check TABLE=sensor_minute
```

On a host with Java 17 and Python 3.11 (`pip install -r requirements.txt`): `bash spark/submit.sh template_job`.

The first run downloads the connectors from Maven through `--packages`; Docker caches them in the `ivy-cache`
volume.

## 3. Environment Variables

| Variable           | Default            | Meaning                                                                         |
| ------------------ | ------------------ | ------------------------------------------------------------------------------- |
| `KAFKA_BOOTSTRAP`  | `127.0.0.1:9092`   | `kafka:29092` inside compose                                                    |
| `CASSANDRA_HOST`   | `localhost`        | `cassandra` inside compose                                                      |
| `KEYSPACE`         | `plant`            | `plant` for solution A, `plant_b` for solution B                                |
| `RUN_MODE`         | `stream`           | `stream`: trigger every `TRIGGER_SECONDS`; `batch`: `availableNow`, then exit   |
| `TRIGGER_SECONDS`  | `5`                | Micro-batch interval of solution A                                              |
| `WATERMARK`        | `30 seconds`       | Maximum accepted lateness                                                       |
| `DEFECT_RATE_THRESHOLD` | `0.05`         | BR5 alert threshold as a decimal (for example, `0.05` = 5%)                    |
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
2. Copy `spark/jobs/template_job.py` to `spark/jobs/brX_<name>.py` and change `JOB` and `TABLE`.
3. Write `transform()`. The final DataFrame contains only table columns; the sink adds `write_ts`.
4. For several tables in one job, call `start_cassandra()` per table and pass every query to `await_all()`.
5. To join two streams (for example sensor-readings and qc-results for OEE), set a watermark on both sides and
   aggregate each side over the same window before joining, or join inside `foreachBatch`.

## 6. Processing Conventions

- **Event time:** always use the record's `ts`, never processing time.
- **Late data:** call `withWatermark("ts", WATERMARK)` before `groupBy(window(...))`. Records later than the
  watermark are dropped; within it, the window is recomputed and upserted over the old row.
- **Output mode:** `update` for aggregates (a window row is rewritten whenever it changes); `append` to write
  once when the window closes, at the cost of the watermark delay.
- **No duplicates on restart:** the checkpoint stores Kafka offsets. An uncommitted micro-batch is replayed
  after a crash, and Cassandra upserts by primary key, so results are not duplicated.
- **Latency:** keep the window's `max(ts)` as `last_event_ts`; end-to-end latency is
  `write_ts - last_event_ts`.
- **Checkpoint reset:** Spark refuses incompatible state after an aggregation change. Delete
  `checkpoints/<keyspace>/<job>/`; the job re-reads from `STARTING_OFFSETS`.

## 7. Raw Parquet

`raw_to_parquet` writes the five topics to `data/raw/<topic>/dt=<date>/hour=<hour>/` with every contract field
plus `kafka_ts`, `partition` and `offset`:

```python
import pandas as pd
df = pd.read_parquet("data/raw/sensor-readings", filters=[("dt", "=", "2026-10-28")])
```

## 8. BR5 Defective Bottles

`spark/jobs/br5_defects.py` reads `qc-results` and writes one-minute per-line counts, rates and counts by defect
type to `defect_rate`, individual failed inspections to `defective_bottles`, and `DEFECT_RATE_HIGH` rows to `alerts`
when the current rate is **greater than** `DEFECT_RATE_THRESHOLD` (default 0.05). All three tables already exist
in `cassandra/tables.cql`. A rate exactly equal to the threshold does not produce an alert.

```bash
make up
# Requires the qc-results producer from issue #15, or QC records published to that topic.
make job JOB=br5_defects RUN_MODE=stream
# In another terminal, after QC records have arrived:
make check TABLE=defect_rate
make check TABLE=defective_bottles
make check TABLE=alerts
```

For a run that drains available events and exits, use `make job JOB=br5_defects RUN_MODE=batch` instead.
`make sample` only publishes `sensor-readings` and cannot exercise BR5. Run transform checks with
`python -m unittest discover -s spark/tests -p test_br5_defects.py` in an environment with PySpark and Java.
The QA page and its screenshot depend on the app skeleton (issue #22) and are not supplied by this Spark job.
