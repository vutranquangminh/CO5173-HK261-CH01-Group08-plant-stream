# eval

Evaluation of solutions A and B on the three criteria. Plan first, then measure (issue #32).

| Script | Criterion | Owner | Issue |
|---|---|---|---|
| Correctness checker (seq_no vs Cassandra, restart test, offline OEE) | Data correctness | Trịnh Hoàng Anh | #7 |
| Latency p50/p95, throughput, CPU/RAM | Performance | @banhca02 | #19 |
| A vs B experiment runner and results table | All three | @banhca02 | #20 |

Write results to `eval/results/` (CSV and charts) so the report cites reproducible numbers.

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
