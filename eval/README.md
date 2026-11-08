# eval

Evaluation of solutions A and B on the three criteria. Plan first, then measure (issue #32).

| Script | Criterion | Owner | Issue |
|---|---|---|---|
| Correctness checker (seq_no vs Cassandra, restart test, offline OEE) | Data correctness | Trịnh Hoàng Anh | #7 |
| Latency p50/p95, throughput, CPU/RAM | Performance | @banhca02 | #19 |
| A vs B experiment runner and results table | All three | @banhca02 | #20 |

Write results to `eval/results/` (CSV and charts) so the report cites reproducible numbers.

## Benchmark tooling (#19)

Run `python -m unittest eval.test_benchmark -v` before sampling. Install
`cassandra-driver`, `kafka-python` and `matplotlib` separately for the Python
collector. Measure only when #3
can produce 12, 48, and 120 machines and the BR jobs and #18 batch scheduler are
running. For each isolated run, start Kafka and Cassandra, start the appropriate
Spark jobs. The former Python `EVAL_PROGRESS_PATH` listener was removed in the
Java migration; the Java SparkSession does not register it. If Spark progress
instrumentation is added separately, give **each job its own path**, e.g.
`data/progress/br1.jsonl`, and do not reuse a file from a previous run. Without
such instrumentation, omit `--spark-progress` and mark consumed-row throughput
unavailable, not zero. Wait for workload warm-up, then start the 15-minute measurement:

```sh
python -m eval.benchmark --solution A --machines 12 --run-id a12-r1 \
  --duration 900 --container ps-kafka --container ps-cassandra --container <spark-container>
python -m eval.report_benchmark eval/results/a12-r1 --output eval/results/summary
```

Repeat for A and B at 12/48/120, three independent runs each, and pass every
run directory to `eval.report_benchmark`. Choose actual running container names
via `docker ps`; include the app container if used. The observer reads five Kafka
topics, Cassandra keyspace `plant` (A) or `plant_b` (B), and samples Docker stats.
Kafka offset differences count **produced**, not consumed, records; Spark
`numInputRows` measures consumed inputs only if the matching progress JSONL is
supplied. Report each Spark query separately: jobs with multiple sinks count
the same source rows multiple times across queries. Do not add their rates or
call these row rates unique accepted records; Kafka retries may repeat events.
CPU percentages are Docker's percentage of **one core**, not percentage of
the container's CPU allotment; record CPU limits externally before judging
targets. This collector does not measure consumer-group lag, backlog growth,
unique event IDs, OOM/restarts, active-only B throughput, or the scheduler's
run start/end. Record these separately for a complete #19/#20 assessment;
do not mark those targets passed from these CSV files alone.
Run IDs cannot be overwritten. Raw CSV and
manifests go to `eval/results/<run-id>/`, combined CSV and PNG charts to
`eval/results/summary/`; commit *actual measured* outputs with workload/seed,
resource limits, hardware, scheduler interval, and full command lines. The
report's A-seconds/B-around-ten-minutes statement is an **expectation**, not a
measured outcome. A run with no rows in a BR table is incomplete, not zero
latency. B's scheduling wait must be included in its timestamps. Full-table
Cassandra reads can be costly; use a fresh dataset and bounded experiment size.
Upserted Cassandra rows reflect the **last** write, not every micro-batch write;
this observer does not reconstruct prior writes or equate output row count with
processed event throughput. Choose fresh keyspaces/checkpoints and preserve the
Spark progress/fixture manifest for reproducibility. `batch_trace` uses `end_ts`
and `material_forecast` uses `generated_ts` as event-time proxies; the `alerts`
and `defective_bottles` tables use `ts` (not `last_event_ts`).

## Correctness (#7)

```bash
bash eval/correctness.sh A      # solution A: streams killed mid-run, then resumed from the checkpoints
bash eval/correctness.sh B      # solution B: two scheduled batch runs
```

The script publishes the scenario in two halves, stops the BR1/BR2 jobs between them (A: `docker kill` of the
running stream; B: the end of a batch run), restarts them from their checkpoints, copies the topics to Parquet and
runs the Spark job `correctness_check`. It writes `eval/results/correctness-<A|B>-<run>.csv` with the columns of
the evaluation plan, one row per metric:

| Metrics | What is compared | Target |
|---|---|---|
| `<topic>_expected`, `_received`, `_missing`, `_duplicates` | Simulator manifests (first..last `seq_no` per key) against the raw Parquet | 0 missing, 0 duplicates |
| `br1_planned_seconds_vs_published` | Seconds counted in `oee_by_line` against the seconds the simulator published | 0 |
| `br1_minutes_missing`, `_extra`, `br1_count_mismatch` | Every whole minute of the run: the job's row against an oracle | 0 |
| `br1_<kpi>_max_abs_error`, `br1_oee_max_rel_error` | Availability, performance, quality, OEE | <= 1e-6, < 0.1 % |
| `br2_<kind>_missing`, `_extra`, `br2_value_mismatch` | `MACHINE_STOP`, `MACHINE_RESUME`, `LINE_STALL` with their `ts` and `value` | 0 |

The oracles recompute BR1 and BR2 from the raw Parquet with window functions over the whole history (`lag` of the
counters and states, `date_trunc` minutes, a running maximum of the last counter change) instead of the jobs'
streaming state, so a lost, duplicated or replayed record, or state lost in the restart, shows up as a
difference. Cassandra upserts by primary key, so a duplicate can never appear as a second row; it shows up as a
wrong count or value instead.

Variables: `SCENARIO` (`production`), `HALF` (300 s per half), `STREAM_SECONDS` (90 s before the kill).

### Results

Measured on 2026-11-02 on a local merge of the member 1 branches (#1a, #3, #4, #2, #5, #6 with the per-second
stall fix, #7; commit `991c521`, not pushed), scenario `production` in two halves of 300 s, 12 machines, seed
profile signals, no QC data yet (#15), on Docker Desktop with 5 GB:

| Solution | Records published / received | Missing | Duplicates | BR1 whole minutes compared | BR1 max OEE error | BR2 alerts compared (stop / resume / stall) | Result |
|---|---|---|---|---|---|---|---|
| A, streams killed and resumed | 7,200 / 7,200 | 0 | 0 | 27 | 0 | 2 / 2 / 2, all matched | [PASS](results/correctness-A-20261102-230327.csv) |
| B, two scheduled batch runs | 7,200 / 7,200 | 0 | 0 | 27 | 0 | 2 / 2 / 2, all matched | [PASS](results/correctness-B-20261102-231327.csv) |

Run it again after #15 and #24 register their generators, so `qc-results` (BR1 quality) and the other topics are
covered too.
