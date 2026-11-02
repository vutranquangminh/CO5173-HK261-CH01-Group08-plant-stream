# eval

Evaluation of solutions A and B on the three criteria. Plan first, then measure (issue #32).

| Script | Criterion | Owner | Issue |
|---|---|---|---|
| Correctness checker (seq_no vs Cassandra, restart test, offline OEE) | Data correctness | TV1 | #7 |
| Latency p50/p95, throughput, CPU/RAM | Performance | TV3 | #19 |
| A vs B experiment runner and results table | All three | TV3 | #20 |

Write results to `eval/results/` (CSV and charts) so the report cites reproducible numbers.

## Benchmark tooling (#19)

Run `python -m unittest eval.test_benchmark -v` before sampling. Install the root
`requirements.txt` for the collector and report charts. Measure only when #3
can produce 12, 48, and 120 machines and the BR jobs and #18 batch scheduler are
running. For each isolated run, start Kafka and Cassandra, start the appropriate
Spark jobs, and record Spark progress with `EVAL_PROGRESS_PATH=/opt/app/data/progress/br1.jsonl`
in the Spark container environment; give **each job its own path**, e.g.
`/opt/app/data/progress/br1.jsonl`. `spark/common/session.py` enables the
listener only when that variable is set. Do not reuse a progress file from a
previous run. Wait for the workload warm-up, then start the 15-minute measurement:

```sh
python -m eval.benchmark --solution A --machines 12 --run-id a12-r1 \
  --duration 900 --container ps-kafka --container ps-cassandra --container <spark-container> \
  --spark-progress data/progress/br1.jsonl --spark-progress data/progress/br5.jsonl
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
