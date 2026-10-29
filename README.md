# plant-stream

**Data Engineering (CO5173)** · Assoc. Prof. Dr. Võ Thị Ngọc Châu · SDH HK261 · Class CH01 · **Group 8** ·
Domain: Manufacturing

| Member | Student ID | Role | GitHub |
|---|---|---|---|
| Vũ Trần Quang Minh | 2670329 | TV2 | [@vutranquangminh](https://github.com/vutranquangminh) |
| Trịnh Hoàng Anh | 2670250 | TV1 | TBD |
| Đàm Đức Huy | 2670293 | TV4 | [@banhca02](https://github.com/banhca02) |
| Ngô Nhật Thiên | 2670374 | TV3 | [@thien-nhat](https://github.com/thien-nhat) |

Mini project for **CO5173 Data Engineering** (Semester 1, 2026–2027): a streaming data platform for a
beverage bottling plant. A simulator publishes machine telemetry, quality checks, production batches,
inventory and production plans to Kafka; Spark Structured Streaming computes 8 business requirements
(BRs) and writes them to Cassandra; a Spring Boot web app shows one page per user group.

## Technology

| Technology | Role |
|---|---|
| Apache Kafka | Ingests simulator data, one topic per data type, keeps the log for replay |
| Spark Structured Streaming (PySpark) | Time windows, joins, writes to Cassandra; the same code runs as streaming (solution A) and batch (solution B) |
| Apache Cassandra | Stores the results of the 8 BRs, tables designed per query |
| Spring Boot | Web app with four pages: Production, Maintenance, QA, Supply |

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

## Team

| Member | User group | Platform work |
|---|---|---|
| TV1 | Production manager (BR1, BR2) | Docker Compose, Kafka, simulator, topic contracts, correctness checks |
| TV2 | Maintenance engineer (BR3, BR4) | Spark job framework, Cassandra keyspaces and tables, raw Parquet, Gold layer |
| TV3 | QA staff (BR5, BR6) | Solution B (batch), evaluation plan, performance benchmark, A vs B experiments |
| TV4 | Supply planner (BR7, BR8) | Spring Boot web app, UI design, report and video assembly |

Work is tracked as GitHub issues (assigned per member, labelled by type, priority, scope, area and BR) on the
[project board](https://github.com/users/vutranquangminh/projects/13), grouped into milestones:

| Milestone | Due | Exit criterion |
|---|---|---|
| M1 Foundations | Sun 1 Nov | sensor-readings flows through Spark into Cassandra and shows on a chart |
| M2 Business requirements | Fri 6 Nov | all 8 BRs run individually (generators by Tue 3 Nov) |
| M3 Integration and solution B | Sun 8 Nov | internal demo of all 8 BRs in one app |
| M4 Evaluation and report | Wed 11 Nov | evaluation results table, report sections drafted |
| M5 Submission | **Fri 13 Nov 2026** | report, slides, 20–30 min video, runnable app (timetable week 11) |

## Workflow

Read [`docs/onboarding/01-reviewable-delivery.md`](docs/onboarding/01-reviewable-delivery.md) before your first
change. In short:

1. **Issue first:** `[plant-stream] <Imperative description>`, with labels, assignee, milestone and the
   Problem / Why Now / Scope / Exclusions / Acceptance Criteria / Risks / Validation sections (use the issue forms).
2. **One branch per issue** from `origin/main`: `plant-stream/<username>/<work-type>/<issue>-<description>`,
   e.g. `plant-stream/thien-nhat/feat/16-defect-detection`.
3. **Conventional Commits**, one concern per commit: `feat(spark): add BR3 machine health job`.
4. **Draft PR** titled `[plant-stream] <Short change description>` with the PR template and `Closes #<issue>`;
   mark it ready for review when validation passes.
5. **One approval, squash merge**, then the branch is deleted.

`main` is protected: pull request with 1 approval, no force push, no deletion, linear history. Never commit
`checkpoints/`, `data/` or `.venv/`.

## Repository layout

```
contracts/   JSON schemas and sample files of the five topics (TV1)
simulator/   simulator and topic generators (TV1, TV3, TV4)
spark/       Spark job framework (common/) and BR jobs (jobs/) (TV2, everyone)
cassandra/   keyspaces and CQL tables for the 8 BRs (TV2)
app/         Spring Boot web app, one page per user group (TV4, everyone)
eval/        correctness, performance and A vs B experiments (TV1, TV3)
report/      report sections, slides and submission files (everyone)
tools/       topic creation, sample producer
docs/        onboarding, technical references, AI usage log, course documents (index: docs/00-index.md)
```

## Running the demo

Only Docker Desktop is needed.

```bash
make demo        # Kafka + Cassandra, 90 s of sample data, template Spark job, row counts
make down        # stop containers, keep data
make clean       # stop containers, delete data, checkpoints and Parquet
make help        # every target
```

Other targets: `make up`, `make sample DURATION=300`, `make job JOB=template_job RUN_MODE=stream`,
`make check`, `make cqlsh`. `make demo` grows with the project: each BR job and the web app are
added to it as they land (issue #1).

For local Python work (Python 3.11): `python3.11 -m venv .venv && .venv/bin/pip install -r requirements.txt`.
See `docs/reference/01-spark-jobs.md` and `docs/reference/02-cassandra-data-model.md` for details.

## Submission

Due **Friday 13 Nov 2026** (timetable week 11). Every submitted file is named with the class and group ID:

| Deliverable | File name |
|---|---|
| Technical report (4–7 sections) | `CH01_Group08_Report.pdf` |
| Slides | `CH01_Group08_Slides.pdf` |
| Video, presentation + demo, 20–30 min | `CH01_Group08_Video.mp4` |

On submission day `main` is tagged `v1.0` and a GitHub Release is created with the report and slide PDFs
attached and a link to the video (videos stay out of git: GitHub rejects files over 100 MB).

AI assistance is recorded in `docs/reference/03-ai-usage.md`, as the syllabus academic integrity policy requires.
