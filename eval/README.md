# eval

Evaluation of solutions A and B on the three criteria. Plan first, then measure (issue #32).

| Script | Criterion | Owner | Issue |
|---|---|---|---|
| Correctness checker (seq_no vs Cassandra, restart test, offline OEE) | Data correctness | Trịnh Hoàng Anh | #7 |
| Latency p50/p95, throughput, CPU/RAM | Performance | @banhca02 | #19 |
| A vs B experiment runner and results table | All three | @banhca02 | #20 |

Write results to `eval/results/` (CSV and charts) so the report cites reproducible numbers.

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
