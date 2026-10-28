# Spark job guide

Every job uses the shared framework in `spark/common/`. Each BR is one file in `spark/jobs/` that
writes to one or more Cassandra tables.

## Components

| File | Content |
|---|---|
| `spark/common/config.py` | Configuration from environment variables (Kafka, Cassandra, keyspace, run mode, watermark, checkpoints) |
| `spark/common/schemas.py` | Topic names and JSON schemas of the five topics, matching the contract |
| `spark/common/session.py` | `get_spark()`: SparkSession configured for Cassandra and the plant time zone |
| `spark/common/streaming.py` | `read_topic()`, `start_cassandra()`, `start_parquet()`, `await_all()`, `day_of()` |
| `spark/jobs/template_job.py` | Template to copy: sensor-readings, 1-minute window per machine, table `sensor_minute` |
| `spark/jobs/raw_to_parquet.py` | Writes raw data of the five topics to hourly Parquet |
| `spark/submit.sh` | Calls `spark-submit` with the Kafka and Cassandra connector packages |

## Running

In Docker (no Java or Spark needed on the host):

```bash
docker compose -f docker-compose.dev.yml up -d
docker compose -f docker-compose.dev.yml run --rm spark template_job
docker compose -f docker-compose.dev.yml run --rm --service-ports spark template_job   # Spark UI on :4040
```

On the host (Java 17, Python 3.11, `pip install -r requirements.txt`):

```bash
bash spark/submit.sh template_job
```

The first run downloads the connectors from Maven through `--packages`, which takes a while; in Docker
they are cached in the `ivy-cache` volume.

## Environment variables

| Variable | Default | Meaning |
|---|---|---|
| `KAFKA_BOOTSTRAP` | `127.0.0.1:9092` | `kafka:29092` inside compose |
| `CASSANDRA_HOST` | `localhost` | `cassandra` inside compose |
| `KEYSPACE` | `plant` | `plant` for solution A, `plant_b` for solution B |
| `RUN_MODE` | `stream` | `stream`: trigger every `TRIGGER_SECONDS`; `batch`: `availableNow`, drain and exit |
| `TRIGGER_SECONDS` | `5` | Micro-batch interval of solution A |
| `WATERMARK` | `30 seconds` | Maximum accepted lateness |
| `STARTING_OFFSETS` | `earliest` | Only used on the first run; afterwards Spark resumes from the checkpoint |
| `PLANT_TZ` | `Asia/Ho_Chi_Minh` | Time zone used for the `day` column |
| `CHECKPOINT_ROOT` | `./checkpoints` | Checkpoints live at `<root>/<keyspace>/<job>/<sink>` |
| `PARQUET_ROOT` | `./data/raw` | Raw Parquet directory |

## Solutions A and B share the code

```bash
# A: continuous
bash spark/submit.sh template_job
# B: scheduled (cron every 10 minutes); each run processes new data, then exits
KEYSPACE=plant_b RUN_MODE=batch bash spark/submit.sh template_job
```

The two modes have separate checkpoints (per keyspace), so they never interfere. Only the trigger
differs and the processing logic is identical, which keeps the A vs B comparison fair.

## Writing a job for a new BR

1. Add the table to `cassandra/tables.cql` following `docs/cassandra-conventions.md`, then re-run
   `docker compose -f docker-compose.dev.yml run --rm cassandra-init` (table creation is idempotent).
2. Copy `spark/jobs/template_job.py` to `spark/jobs/brX_<name>.py` and change `JOB` and `TABLE`.
3. Write `transform()`. The final DataFrame must contain only the table columns; the sink adds `write_ts`.
4. Several tables in one job: call `start_cassandra()` per table and pass all queries to `await_all()`.
5. Joining two streams (e.g. OEE needs sensor-readings and qc-results): set a watermark on both sides
   and aggregate each side over the same window before joining, or join inside `foreachBatch`.

## Processing conventions

- **Event time**: always use the record's `ts` column, never processing time.
- **Late data**: call `withWatermark("ts", WATERMARK)` before `groupBy(window(...))`. Records later than
  the watermark are dropped; within the watermark, the window is recomputed and upserted over the old row.
- **Output mode**: use `update` for aggregates (a window row is rewritten whenever it changes). Use
  `append` to write once when the window closes (adds the watermark delay).
- **No duplicates on restart**: the checkpoint stores Kafka offsets. If a job dies mid-batch, the
  uncommitted micro-batch is replayed, and Cassandra upserts by primary key, so results are not duplicated.
- **Latency**: keep the window's `max(ts)` as `last_event_ts`; end-to-end latency =
  `write_ts - last_event_ts`.
- **Deleting checkpoints**: needed when the aggregation logic or state schema changes (Spark refuses
  incompatible state). Delete `checkpoints/<keyspace>/<job>/` and the job re-reads from `STARTING_OFFSETS`.

## Raw Parquet

`raw_to_parquet` writes the five topics to `data/raw/<topic>/dt=<date>/hour=<hour>/`, with every
contract field plus `kafka_ts`, `partition` and `offset`. Read it back with pandas:

```python
import pandas as pd
df = pd.read_parquet("data/raw/sensor-readings", filters=[("dt", "=", "2026-10-28")])
```
