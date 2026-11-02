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

## 8. BR6 Batch Traceability

`spark/jobs/br6_batch_trace.py` listens for completed `mes-batches` events (`end_ts` present). On each completion
micro-batch it reads bounded Kafka snapshots of `qc-results` and `sensor-readings`, joins only matching lines and
events in `[start_ts, end_ts)`, then upserts one row per `batch_id` into `batch_trace`. Replayed QC bottle IDs and
sensor `(machine_id, seq_no)` events are deduplicated before aggregation. QC counts and sensor averages
are computed **separately** before joining so 10 bottles/second do not multiply the four machine readings.
`lots` becomes a material-to-lot lookup; `worst_machine` is the machine with the highest mean vibration during the
batch (lexicographic machine ID breaks ties). A finished batch without QC or sensor data still has a trace row:
counts/rate are zero, missing machine averages are null. A MES start event alone does not create a trace row.

```bash
make up
# Publish qc-results + mes-batches from issue #15 and sensor-readings from the core simulator (#3).
make job JOB=br6_batch_trace RUN_MODE=stream
# Or: make job JOB=br6_batch_trace RUN_MODE=batch KEYSPACE=plant_b
make check TABLE=batch_trace
```

Run local transform checks: `python -m unittest discover -s spark/tests -p test_br6_batch_trace.py -v` in an
environment with PySpark and Java. The QA batch lookup UI and screenshot depend on app issue #22; the branch here
adds the data pipeline only. The snapshots assume QC and sensor events for a batch have reached Kafka **before** its
closing MES event; the producer must enforce this barrier across topics. A late QC/sensor event after completion
will not trigger recomputation on its own. The snapshots scan Kafka's retained history on every MES micro-batch;
limit their replay size or adopt a persisted indexed source before large-scale benchmarks. The connector needs
Kafka retention longer than the maximum open batch duration.
