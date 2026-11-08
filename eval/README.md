# eval

Evaluation of solutions A and B on the three criteria. Plan first, then measure (issue #32).
The definitions, methods and proposed targets are in `docs/reference/04-evaluation-plan.md`.
Team approval of the targets on the #32 PR is required before collecting measurements.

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

## A/B comparison (#20)

Run `python -m eval.compare_ab` to produce `eval/results/ab_comparison.csv`,
`eval/results/ab_comparison.md` (ten criteria from plan #32) and
`eval/results/ab_runs.csv` (each observation). These files initially contain
**BLOCKED**, not invented scores: #32 must be approved and #7/#18/#19 must
deliver paired raw evidence. Do not call OBSERVED a target pass. After the
approved plan is merged, run with `--approved-plan-sha <approved-git-sha>`;
this argument is an assertion by the operator, not independent approval
verification. Archive a copy of the approved plan with the results.

`python -m eval.run_ab path/to/suite.json` runs the same five operator-supplied
argv commands for A and B (in order: `reset`, `replay`, `measure`,
`correctness`, `effectiveness`). A config contains `fixture` (existing file),
`machines` (12/48/120), `scenario`, `repetition` (1/2/3) and `commands`
(object with those five keys, each a JSON array of executable and arguments).
Use `{keyspace}` in the reset argv and `{fixture}` in replay argv; the runner
also exports `KEYSPACE=plant`/`plant_b` and `RUN_MODE=stream`/`batch` and
supports `{solution}`, `{run_id}`, `{results}`, `{machines}`, `{scenario}` and
`{repetition}` substitutions. Configure **real**, blocking commands: A's
measurement must stop its streaming jobs after the observation interval; B's
measurement must include the actual 600-second scheduler and drain. Reset
Kafka/replay offsets and only the selected keyspace/checkpoints between runs
without destroying the other run's archived evidence. A shared input *file*
SHA is necessary but not sufficient: verify replay offsets and event timing
are identical. Command stdout/stderr and time stamps are archived under
`eval/results/raw/<scenario>-<machines>-r<repetition>/`. Nonzero exits stop the
suite; it never rewrites an existing suite. The runner does not infer verdicts
or auto-register `evidence.jsonl` entries.

Put actual raw files under `eval/results/raw/` and register them in
`eval/results/evidence.jsonl` (one JSON object per observed criterion/solution/
repetition). Required keys: `criterion`, `solution` (`A`/`B`), `run_id`,
`workload_machines` (12/48/120), `scenario`, `input_sha256` (SHA-256 of the
*same frozen fixture* for A/B), `metric` (descriptive text with units),
`evidence_path` (relative path **inside** `eval/results/`) and
`evidence_sha256` (SHA-256 of that file). Optional `repetition` is 1–3,
`status` can be OBSERVED/FAIL/BLOCKED, and `reason` explains omissions. For
example, #19's `latency_raw.csv` is a valid raw file but its numeric p50/p95,
table, scale and timestamps must be reported honestly in `metric` using the
calculation from `eval.report_benchmark` once #19 has merged; Kafka offsets
measure produced records, **not** processing completeness or consumed events.
The raw file hash is checked before using a record. An unmatched A/B fixture,
missing raw file or absent criterion cannot pass; performance needs three
matched repetitions per scale. Match topic offsets, seed, timestamp spacing,
resource caps and scenario as required by #32 before claiming the fixture is
identical. For a complete evaluation run the same measurement suite with
isolated keyspaces/checkpoints at each scale and scenario, using three runs
after warm-up for performance. Record the #18 schedule logs, #7 oracle and
restart evidence, #19 raw measurements, UI screenshots and page-load timings.
This aggregator does not run the simulator or certify thresholds automatically.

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
