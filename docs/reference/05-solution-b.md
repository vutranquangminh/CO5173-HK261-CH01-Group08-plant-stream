# Solution B: scheduled Spark batch (#18)

Solution B uses **the same Spark jobs, input Kafka topics, event parsing,
transformations, and Cassandra table schemas** as solution A. It is not a new
processing engine. The scheduler is `tools/batch_b.py`, run on the host with
Docker Compose installed; it invokes each job with `RUN_MODE=batch` and
`KEYSPACE=plant_b`. Each job drains currently available Kafka offsets via
Structured Streaming `availableNow` and exits. The next cycle starts 600
seconds after the previous *scheduled* start, not 600 seconds after completion.
Cycles never overlap: if work exceeds 600 seconds, missed slots are skipped.

| Dimension | A | B |
| --- | --- | --- |
| Job source code / Kafka input | Same jobs/topics | Same jobs/topics |
| Run mode | `stream`, continuous process | `batch`, one finite `availableNow` run per cycle |
| Scheduling | Processing-time trigger every 5 s (raw Parquet every 60 s) | Host scheduler launches jobs every 600 s; missed slots skipped |
| Cassandra output | `plant` | `plant_b`, same table definitions |
| Checkpoints | `checkpoints/plant/<job>/<sink>` | `checkpoints/plant_b/<job>/<sink>` |
| Freshness | Continuous incremental results | Results update only after scheduled job writes; up to one interval plus processing time |
| Reuse of offsets | Persistent A checkpoints | Persistent independent B checkpoints; second cycle consumes only new offsets |
| Parquet sink | Optional separate raw ingestion | Do not schedule `raw_to_parquet` with A concurrently: it writes the same Parquet directory and is not needed for the Cassandra BR jobs |

## Run and validate

Initialize services with `make up` and produce events before and between
cycles. In this checkout only `template_job` exists on main; as BR jobs merge,
pass the **same job names as A** using repeated `--job` options with their
corresponding Cassandra tables. Run from the repository root:

```sh
python -m tools.batch_b --job template_job:sensor_minute --max-runs 2
```

For BR5/BR6 after their PRs merge, an example is `--job
br5_defects:defect_rate,defective_bottles,alerts --job
br6_batch_trace:batch_trace`; confirm actual output table names before use.
The default indefinite run uses a 600-second interval. A short `--interval`
is only for local scheduler tests, **not** evidence of the ten-minute criterion.
The scheduler logs each command, UTC start/finish, exit status and actual
`SELECT COUNT(*)` output for each configured table in
`data/batch_b_runs.jsonl` (ignored by Git). A count only increases when new
distinct primary keys arrive: updates can change a row without increasing
COUNT. Inspect the table contents/write_ts when checking updates. Save two
consecutive successful 600-second cycles with input arriving between cycles,
A failing job, failed count, or job whose configured tables are *all* empty
is recorded as a failure; an empty alerts table alone can be expected. Restarting the scheduler keeps
checkpoints and appends to the log; compare UTC timestamps to verify the
actual interval. Run A separately with `KEYSPACE=plant RUN_MODE=stream`.

Current limitation: only the template job is in `main`; there is no integrated
eight-BR demonstration until the other jobs and simulator are merged.