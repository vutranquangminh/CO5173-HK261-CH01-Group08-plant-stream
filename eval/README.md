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
