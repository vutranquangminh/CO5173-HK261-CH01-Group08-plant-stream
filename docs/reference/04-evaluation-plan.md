# Evaluation Plan: Solutions A and B

**Document version:** 1.0 (proposed; targets require team approval)
**Last updated:** 2026-11-02
**Audience:** Group 8; owners of correctness (#7), benchmarking (#19), experiments (#20), and report section 5 (#21)

This document defines **all criteria before measurement**. It is a protocol, not an evaluation result. Solution A
streams continuously into `plant`; solution B runs scheduled `availableNow` jobs into `plant_b`. Both must process
the same frozen input and use the same BR logic. Numeric targets below are **proposals**, not team-agreed targets;
the issue owner must obtain and record approval on the PR before declaring issue #32 complete or running #7/#19/#20.

## 1. Approval and freeze gate

Before collecting results, TV1–TV4 review every row in sections 3–5 and agree on the targets, workload, and
attribution rules. Record approvals or requested changes in the #32 PR, then merge the approved version. Save the
approved commit SHA alongside every result. A changed threshold or method after a run requires a new plan version
and a new run; do not quietly tune targets to the observed measurements. The acceptance check for this plan is:
every criterion below has a definition, metric, method, and proposed target; all four user groups are covered;
the team explicitly approves the targets on the PR. **Approval status: pending team review.**

## 2. Common experimental protocol

1. Freeze a reproducible, timestamped fixture containing all five topics (`sensor-readings`, `qc-results`,
   `mes-batches`, `erp-inventory`, `production-plan`) with a known seed, scenario, emitted IDs and sequence ranges.
   Include normal operation, machine stop, rising defects, defective batch, shortage, and forecast-demand cases.
   Save the fixture manifest: git SHA, generator parameters, start/end UTC, count per topic/key, and SHA-256 of
   the input. If a required generator/BR is unavailable, mark its criterion **blocked**, never pass.
2. Replay identical payloads and event-time spacing to isolated A and B runs (or reset separate Kafka topics and
   checkpoints). Keep the same machines, shift plans, seed, Spark transformation, Kafka partitions, Cassandra
   schema, resources, and host. Record topic offsets and the exact replay range; prevent stale rows from previous
   runs by using fresh keyspaces or explicitly documented resets. Do not compare A on live input with B on a
   different history. Use `PLANT_TZ=Asia/Ho_Chi_Minh` for both.
3. Set A's micro-batch trigger to 5 seconds. Schedule B every 10 minutes **if #18 implements that interval**;
   record the actual schedule and all start/finish times. B's latency includes time waiting for the schedule.
   For fairness compare the same event range, not just the records B happened to consume before its run ended.
4. For performance: run 12, 48, and 120 machine-equivalents, with 4 machines per line and 10 QC bottles/s per
   line where the corresponding fixture is available. Scale line IDs, QC and plan volume consistently, or label
   the workload *sensor-only* and do not generalize its result to eight BRs. At each scale run >= 15 minutes of
   steady load after >= 2 minutes of warm-up; repeat 3 times with new run IDs and identical input. If hardware
   cannot sustain the workload, record it as a failed scale, not as a smaller substitute. The current 120-second
   QA fixture is not a substitute for this workload; extend it in #19/#20 and document its configuration.
5. Keep a UTC clock and clock-sync check on producer, Spark, Cassandra and dashboard hosts; record timezone and
   observed skew. Compare events only after both solutions have finished the same replay range. Archive raw
   measurements, scripts/commands, machine specs (CPU/RAM), configuration, failure logs and summary CSV/charts
   under `eval/results/` (#7/#19/#20). Never report invented measurements; report median of three runs and each
   run separately. A target is **met** only when all applicable scale/scenario runs pass; `N/A` needs a reason.

## 3. Data correctness (owner #7, compare again in #20)

| Criterion | Definition and metric | Measurement method | Proposed target |
| --- | --- | --- | --- |
| Input completeness | For each topic and logical producer key, compare unique `(key, seq_no)` in producer manifest with Kafka replay range; report missing count, duplicate-event count and unexpected count. | Count producer acknowledgements, Kafka offsets/keys, and parsed records; reconcile each run ID. `seq_no` is per logical producer, not globally contiguous across independent producers. | Zero missing, zero unexpected and zero duplicate *logical IDs* for controlled input; broker retries must not inflate result rows. |
| Processing completeness | Every valid event required for an output is reflected once in the final result; invalid/late events are accounted for separately. Metric: missing/extra output keys, raw parse rejection count, late-event count. | Independently compute reference outputs from the frozen fixture; compare normalized primary keys and values to both keyspaces after draining. Include events within and beyond the configured watermark. | Zero unexplained missing or extra output keys; every excluded event counted with a documented reason. |
| Restart/idempotency | A restart or replay of an uncommitted micro-batch must not duplicate final Cassandra rows or change final values. | Interrupt Spark after ingest, restart from the same checkpoint and replay IDs; compare primary-key sets, row counts and values before/after with an uninterrupted reference run. | Zero duplicate primary keys or changed final values (ignore `write_ts`). |
| KPI accuracy | Eight BR outputs match an independent expected oracle on the fixture. Numeric metrics: absolute error for counts, max absolute error for rates/scores/forecasts; alert/trace key-set equality. | Compute expected OEE components from per-machine count deltas and planned time; independently calculate health/repair order, QC per-minute counts/types and threshold, batch-to-lot mapping, shortages and forecast. Compare A and B to the same oracle, not to each other alone. | Exact integer counts, IDs, types, alert/trace sets and ordering where specified; numeric error <= 1e-6 for deterministic formulas, or an explicitly PR-approved tolerance for approximations. |

**Caveats:** Cassandra is an upsert sink; its row count alone cannot prove that every input event was processed.
`qc-results` can contain many OK bottles without a corresponding row in `defective_bottles`. Use topic-level
counts and an independent oracle, and distinguish source duplicate delivery from duplicated result rows. For
event-time windows wait for the watermark to close (or use final drained aggregates) before comparing final values.

## 4. Performance (owner #19, A/B comparison #20)

| Criterion | Definition and metric | Measurement method | Proposed target |
| --- | --- | --- | --- |
| End-to-end latency | `write_ts - last_event_ts` in seconds for eligible time-series rows; p50/p95 by table and workload, measured per run. This is *latest-contributing-event-to-write*, not producer-to-screen latency; a window's first event has greater delay. | Read `last_event_ts` and `write_ts` from Cassandra after each run. For tables without `last_event_ts` (e.g. `alerts`, `defective_bottles`), use their event `ts` and label the metric separately; exclude neither negative nor extreme values silently, investigate clock skew. For B include the scheduled wait; also report schedule-to-write time separately. | Proposed p95 (12/48/120 machines): A <= 30/60/120 s, B <= 660/720/900 s. Report p50 without a pass threshold. Approve or change these values on the PR before measurement. |
| Ingest/processing throughput | Unique accepted source events per second and final processed events per second; backlog growth from Kafka offset lag. | Count unique IDs from producer/Kafka and consumed offsets over the steady 15-minute interval. Report input vs output rates per topic and backlog at start/end. B's average throughput includes idle time; also report active-run throughput. | At 12/48/120 machines: consumed >= 99% of valid offered events by end of the drain, no sustained lag growth for A, B finishes each scheduled run before the next; do not present only the machine-event rate as full-workload throughput. |
| CPU/RAM cost | Per-service CPU usage (% of allotted cores) and peak resident memory/working set (MiB), plus total footprint. | Sample Docker/container stats once per second for Kafka, Spark, Cassandra and app during warm-up and steady load; report peak and p95 per service and host specs, same resource caps for A/B. | Proposed: zero OOM/container restarts, peak RAM <= 90% of the agreed per-service limit and p95 CPU <= 80% of allotted cores at each scale. Agree and record numeric limits/host specs before measuring. |

**Reporting rule:** the 48/120-machine targets and resource limits are proposals, not extrapolated measurements.
They are explicit approval items in the PR; if the team cannot agree, mark the target unresolved rather than
marking performance as passed. For BRs whose tables lack a suitable event timestamp, report the omission and the
metric source instead of applying `write_ts - last_event_ts` to nonexistent columns.

## 5. Effectiveness (owner #20, report #21)

| Criterion | Definition and metric | Measurement method | Proposed target |
| --- | --- | --- | --- |
| Eight-BR checklist | A BR is demonstrated only when its input, output row, and expected user-facing decision can be shown; count passed BRs / 8 for A and B separately. | On the frozen fixture, check BR1 OEE; BR2 stop alert; BR3 health; BR4 repair rank; BR5 defect rate/bottles/alert; BR6 lot trace; BR7 shortage alert; BR8 consumption forecast. Attach an input example, expected value and screenshot/query evidence per BR. | 8/8 BRs for each solution; blocked/unimplemented is not passed. |
| Four user scenarios | Whether a user can act on the displayed result, not just whether a table contains rows; passed scenarios / 4 per solution. | Production manager identifies stopped line and OEE change; maintenance engineer chooses machine from health and repair plan; QA finds latest defective bottle/threshold alert and traces batch to material lot; supply planner identifies shortage and uses forecast to plan reorder. Verify line/day filters, timestamps and links to evidence with a reviewer. | 4/4 scenarios demonstrable for both A and B; each scenario's BR-specific assertions pass. |
| Page response time | User request-to-usable-page time in seconds; p50/p95 separately for each of four pages and each keyspace. | Warm the app, then time 30 requests per page using the same day/line and non-empty data; measure backend and browser render separately if possible. Record cache state, refresh interval and query sizes; time full page load, not only HTTP status. | p95 < 2 s per page (per `app/README.md`); no error or empty response when matching data exists. |

## 6. Result record and handoff

For each criterion, store `criterion`, `solution`, `run_id`, `workload_machines`, `scenario`, `input_sha256`,
`code_sha`, `plan_sha`, `metric`, `unit`, `observed`, `target`, `pass_fail_blocked`, `method_command`, and
`evidence_path`. Separate raw observations from calculated summaries and screenshots; label a blocked dependency
with its issue number. #7 owns correctness evidence; #19 owns performance sampling; #20 performs the identical
A/B runs and assembles the comparative results; #21 cites the measured results, not the proposed targets.
This plan deliberately does **not** execute those measurements.