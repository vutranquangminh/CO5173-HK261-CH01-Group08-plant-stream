# plant-stream

Mini project for **CO5173 Data Engineering** (Semester 1, 2026–2027): a streaming data platform for a
beverage bottling plant. A simulator publishes machine telemetry, quality checks, production batches,
inventory and production plans to Kafka; Spark Structured Streaming computes 8 business requirements
(BRs) and writes them to Cassandra; a Streamlit app shows one page per user group.

## Technology

| Technology | Role |
|---|---|
| Apache Kafka | Ingests simulator data, one topic per data type, keeps the log for replay |
| Spark Structured Streaming (PySpark) | Time windows, joins, writes to Cassandra; the same code runs as streaming (solution A) and batch (solution B) |
| Apache Cassandra | Stores the results of the 8 BRs, tables designed per query |
| Streamlit | Four-page app: Production, Maintenance, QA, Supply |

Raw data is also written to hourly Parquet files for offline recomputation and for solution B.

## Kafka topics (the contract between members)

| Topic | Key | Main fields |
|---|---|---|
| `sensor-readings` | machine_id | ts, line, machine_id, seq_no, state, bottle_count, vibration, temp, pressure, current |
| `qc-results` | line | ts, line, bottle_id, batch_id, result, score |
| `mes-batches` | batch_id | batch_id, line, product, start_ts, end_ts, lots |
| `erp-inventory` | material | ts, material, qty_received, qty_on_hand, reorder_point, lead_time_days |
| `production-plan` | line | shift_date, shift, line, product, target_bottles |

## Business requirements

| BR | Owner | Cassandra table | Page |
|---|---|---|---|
| BR1 Live OEE per line | TV1 | `oee_by_line` | Production |
| BR2 Machine stop alerts | TV1 | `alerts` | Production |
| BR3 Machine health score | TV2 | `machine_health` | Maintenance |
| BR4 Risk-based repair plan | TV2 | `repair_plan` | Maintenance |
| BR5 Defective bottle detection | TV3 | `defect_rate`, `defective_bottles` | QA |
| BR6 Defective batch traceability | TV3 | `batch_trace` | QA |
| BR7 Material shortage alerts | TV4 | `inventory_now`, `alerts` | Supply |
| BR8 Consumption forecast | TV4 | `material_forecast` | Supply |

## Team and branches

| Member | User group | Platform work | Branch |
|---|---|---|---|
| TV1 | Production manager (BR1, BR2) | Docker Compose, Kafka, simulator, topic contracts, correctness checks | `feature/tv1-ingestion` |
| TV2 | Maintenance engineer (BR3, BR4) | Spark job framework, Cassandra keyspaces and tables, raw Parquet | `feature/tv2-spark-cassandra` |
| TV3 | QA staff (BR5, BR6) | Solution B (batch), performance benchmark, A vs B experiments | `feature/tv3-batch-eval` |
| TV4 | Supply planner (BR7, BR8) | Streamlit app, UI design, report and video assembly | `feature/tv4-app` |

Tasks are tracked as GitHub issues, labelled `tv1`–`tv4` and `br1`–`br8`, grouped into milestones:

| Milestone | Due | Exit criterion |
|---|---|---|
| M1 Foundations | Sun 1 Nov | sensor-readings flows through Spark into Cassandra and shows on a chart |
| M2 Business requirements | Fri 6 Nov | all 8 BRs run individually (generators by Tue 3 Nov) |
| M3 Integration and solution B | Sun 8 Nov | internal demo of all 8 BRs in one app |
| M4 Evaluation and report | Wed 11 Nov | evaluation results table, report sections drafted |
| M5 Submission | **Fri 13 Nov 2026** | report, slides, 20–30 min video, runnable app (timetable week 11) |

## Workflow

- `main` is protected: changes go through a pull request with at least 1 approval; no force pushes,
  no deletion, linear history.
- PRs are **squash merged**: one commit per PR on `main`, titled after the PR.
- Work on your own branch and open a PR when a piece runs end to end. Reference the issue with
  `Closes #<n>` in the PR description.
- After your PR is squash-merged, sync your branch before continuing:
  ```bash
  git fetch origin && git merge origin/main
  ```
  Your branch keeps its old commits, but the next PR only shows changes made after the merge.
- Never commit `checkpoints/`, `data/` or `.venv/` (already in `.gitignore`).

## Repository layout (once the PRs are merged)

```
cassandra/   keyspaces and CQL tables for the 8 BRs
spark/       Spark job framework (common/) and jobs (jobs/)
tools/       topic creation, sample producer, Cassandra checks
docs/        Spark job guide, Cassandra conventions
simulator/   simulator and topic generators (TV1, TV3, TV4)
app/         Streamlit app (TV4)
```

## Running the dev stack

Requires Docker Desktop and Python 3.11.

```bash
docker compose -f docker-compose.dev.yml up -d          # Kafka, Cassandra, topics and tables
python3.11 -m venv .venv && source .venv/bin/activate && pip install -r requirements.txt
python tools/produce_sample.py                           # fake sensor-readings for 12 machines
docker compose -f docker-compose.dev.yml run --rm spark template_job
python tools/check_cassandra.py sensor_minute
```

See `docs/spark-job-guide.md` and `docs/cassandra-conventions.md` for details.
