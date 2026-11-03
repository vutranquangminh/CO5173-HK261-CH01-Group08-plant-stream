# eval

Evaluation of solutions A and B on the three criteria. Plan first, then measure (issue #32).

| Script | Criterion | Owner | Issue |
|---|---|---|---|
| Correctness checker (seq_no vs Cassandra, restart test, offline OEE) | Data correctness | Trịnh Hoàng Anh | #7 |
| Latency p50/p95, throughput, CPU/RAM | Performance | @banhca02 | #19 |
| A vs B experiment runner and results table | All three | @banhca02 | #20 |

Write results to `eval/results/` (CSV and charts) so the report cites reproducible numbers.

## Solution B scheduler (#18, Java)

Build the Java tools jar and run the scheduler **on the host** (it invokes Docker
Compose and `cqlsh` itself). From the repository root:

```sh
make build
java -cp tools/target/plant-stream-tools.jar vn.edu.hcmut.plantstream.tools.BatchBScheduler \
  --job br1_oee:oee_by_line --job br5_defects:defect_rate,defective_bottles,alerts \
  --job br6_batch_trace:batch_trace --interval 600 --max-runs 2
```

Omit `--max-runs` for continuous operation. Cycles never overlap; each job runs
with `RUN_MODE=batch` and `KEYSPACE=plant_b`. The scheduler appends UTC start/end,
commands, exit status and CQL row counts to `data/batch_b_runs.jsonl`; it marks
empty results and command failures unsuccessful. Run it only after Kafka, Cassandra,
the `plant_b` tables and the simulator are ready. Unlike `make demo`, it executes
the registered Java BR jobs. `tools/batch_b.py` is historical Python reference
code; use the Java class for new measurements.
