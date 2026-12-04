# plant-stream

**Data Engineering (CO5173)** · Assoc. Prof. Dr. Võ Thị Ngọc Châu · SDH HK261 · Class CH01 · **Group 8** ·
Domain: Manufacturing

| Member | Student ID | GitHub | Area |
|---|---|---|---|
| Trịnh Hoàng Anh | 2670250 | pending | Ingestion and production (BR1, BR2) |
| Vũ Trần Quang Minh | 2670329 | [@vutranquangminh](https://github.com/vutranquangminh) | Processing and maintenance (BR3, BR4) |
| Đàm Đức Huy | 2670293 | [@banhca02](https://github.com/banhca02) | Evaluation and quality (BR5, BR6) |
| Ngô Nhật Thiên | 2670374 | [@thien-nhat](https://github.com/thien-nhat) | Web app and supply (BR7, BR8) |

Mini project for **CO5173 Data Engineering** (Semester 1, 2026–2027): a streaming data platform for a
beverage bottling plant. A simulator publishes machine telemetry, quality checks, production batches,
inventory and production plans to Kafka; Spark Structured Streaming computes 8 business requirements
(BRs) and writes them to Cassandra; a Spring Boot web app shows one page per user group. Everything is Java 17,
built with Maven.

## Run the application (BR1–BR8)

On Linux or WSL2, install Docker Engine with Compose v2 and use Bash:

```bash
chmod +x start.sh stop.sh
./start.sh
# Later, stop while retaining data:
./stop.sh
```

Open http://localhost:8088 for Angular and http://localhost:4041 for Spark UI. The launcher builds the Java
simulator, Spark jobs and web application from this checkout, initializes Kafka/Cassandra and BR3 baselines,
then starts solution A and scheduled solution B. There is no separate walkthrough server or Python producer.
BR8 needs seven complete days of input history; a fresh startup does not supply that history automatically.
See [run and submission instructions](docs/reference/08-running-submission.md) for inputs, logs and source packaging.

## Technology

| Technology | Role |
|---|---|
| Apache Kafka | Ingests simulator data, one topic per data type, keeps the log for replay |
| Spark Structured Streaming (Java) | Time windows, joins, writes to Cassandra; the same code runs as streaming (solution A) and batch (solution B) |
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
| BR1 Live OEE per line | Trịnh Hoàng Anh | `oee_by_line` | Production |
| BR2 Machine stop alerts | Trịnh Hoàng Anh | `alerts` | Production |
| BR3 Machine health score | @vutranquangminh | `machine_health` | Maintenance |
| BR4 Risk-based repair plan | @vutranquangminh | `repair_plan` | Maintenance |
| BR5 Defective bottle detection | @banhca02 | `defect_rate`, `defective_bottles` | QA |
| BR6 Defective batch traceability | @banhca02 | `batch_trace` | QA |
| BR7 Material shortage alerts | @thien-nhat | `inventory_now`, `alerts` | Supply |
| BR8 Consumption forecast | @thien-nhat | `material_forecast` | Supply |

## Team

| Owner | User group | Platform work |
|---|---|---|
| Trịnh Hoàng Anh | Production manager (BR1, BR2) | Docker Compose, Kafka, simulator, topic contracts, correctness checks |
| @vutranquangminh | Maintenance engineer (BR3, BR4) | Spark job framework, Cassandra keyspaces and tables, raw Parquet, Gold layer |
| @banhca02 | QA staff (BR5, BR6) | Solution B (batch), evaluation plan, performance benchmark, A vs B experiments |
| @thien-nhat | Supply planner (BR7, BR8) | Spring Boot web app, UI design, report and video assembly |

Work is tracked as GitHub issues (assigned per member, labelled by type, priority, scope, area and BR) on the
[project board](https://github.com/users/vutranquangminh/projects/13), grouped into milestones:

| Milestone | Due | Exit criterion |
|---|---|---|
| M1 Foundations | Sun 1 Nov | Java build, contracts, simulator, app skeleton; sensor data on a chart in the app |
| M2 Business requirements | Wed 4 Nov | all 8 BRs run individually (generators by Mon 2 Nov) |
| M3 Integration and solution B | Thu 5 Nov | internal demo of all 8 BRs in one app |
| M4 Evaluation and report | Fri 6 Nov | evaluation results table, full report draft |
| M5 Team deadline | **Sat 7 Nov 2026** | report, slides, 20–30 min video, runnable app |

Official submission is Fri 13 Nov 2026 (timetable week 11); 8-12 Nov is buffer. Owners, order and dependencies:
[`docs/onboarding/03-delivery-plan.md`](docs/onboarding/03-delivery-plan.md).

## Workflow

New here? Start with [`docs/onboarding/02-getting-started.md`](docs/onboarding/02-getting-started.md) and the
[architecture overview](docs/reference/00-architecture.md). Read
[`docs/onboarding/01-reviewable-delivery.md`](docs/onboarding/01-reviewable-delivery.md) before your first
change. In short:

1. **Issue first:** `[plant-stream] <Imperative description>`, with labels, assignee, milestone and the
   Problem / Why Now / Scope / Exclusions / Acceptance Criteria / Risks / Validation sections (use the issue forms).
2. **One branch per issue** from `origin/main`: `plant-stream/<username>/<work-type>/<issue>-<description>`,
   e.g. `plant-stream/banhca02/feat/16-defect-detection`.
3. **Conventional Commits**, one concern per commit: `feat(spark): add BR3 machine health job`.
4. **Draft PR** titled `[plant-stream] <Short change description>` with the PR template and `Closes #<issue>`;
   mark it ready for review when validation passes.
5. **One approval, squash merge**, then the branch is deleted.

`main` is protected: pull request with 1 approval, no force push, no deletion, linear history. Never commit
`checkpoints/`, `data/` or `target/`.

## Repository layout

```
contracts/   JSON schemas and sample files of the five topics
simulator/   simulator and topic generators
spark/       Spark jobs, Maven module spark-jobs: framework and BR jobs
cassandra/   keyspaces and CQL tables for the 8 BRs
app/         Spring Boot web app, one page per user group
eval/        correctness, performance and A vs B experiments
report/      report sections, slides and submission files (everyone)
tools/       topic creation, sample producer (Maven module tools)
docs/        onboarding, technical references, AI usage log, course documents (index: docs/00-index.md)
```

## Running the demo

Only Docker Desktop is needed, with at least 5 GB of memory for Docker (6 GB with the web app). On Windows,
`C:\Users\<you>\.wslconfig` with `[wsl2]` and `memory=5GB`, then `wsl --shutdown`; run `make` in Git Bash.

```bash
make demo        # the whole system in the background (first run: 5 minutes, then about 1)
make logs        # follow it (Ctrl+C stops following, not the system)
make check TABLE=oee_by_line
make down        # stop everything, keep data
make clean       # stop everything, delete data, checkpoints, Parquet and build output (keeps the Kaggle files)
make help        # every target
```

`make demo` builds the Java modules, starts Kafka and Cassandra, prepares the seed (`make seed`) when the Kaggle
files are in `data/seed/azure-pdm/` and no profile exists yet, then starts in the background:

| Service        | What runs                                                                                     |
| -------------- | --------------------------------------------------------------------------------------------- |
| `demo-sim`     | The simulator in real time, scenario `DEMO_SCENARIO` (`demo`: the four stories, 15 minutes)   |
| `demo-streams` | Every streaming job of solution A in one Spark application: `DEMO_STREAM_JOBS`                |
| `demo-batch`   | Batch jobs on a schedule (`spark/schedule.sh`): `DEMO_ONCE_JOBS` at the start, `DEMO_HOURLY_JOBS`, `DEMO_DAILY_JOBS` |
| `backend`, `frontend` | The web app, once `docker-compose.app.yml` is in the repository (#22)                 |

A listed job that is not in the jar is skipped with a log line, so a job joins the demo as soon as its PR is merged
and listed. Add a new streaming job to the default
of `DEMO_STREAM_JOBS` in `docker-compose.dev.yml` in your BR's PR. Measured on Windows 11, Docker Desktop with 5 GB:
the first OEE rows less than 30 s after `make demo` returns; Spark 1.1 GB, Cassandra 1.5 GB, Kafka 0.4 GB,
simulator 0.2 GB.

Other targets: `make up`, `make sim SCENARIO=production` (plant simulator, see `simulator/README.md`),
`make seed` (Azure PdM seed, once, after unzipping the Kaggle files into `data/seed/azure-pdm/`),
`make smoke` (quick check: 90 s of sample data, template job, row counts), `make sample DURATION=300`,
`make job JOB=template_job RUN_MODE=stream`, `make check`, `make cqlsh`.

`make build` and `make test` compile and test the Java modules in a Maven container. For IDE work install JDK 17
and Maven 3.9, then run `mvn -B verify` at the root.
See `docs/reference/01-spark-jobs.md` and `docs/reference/02-cassandra-data-model.md` for details.

## Submission

Team deadline **Saturday 7 Nov 2026**; official submission Friday 13 Nov 2026 (timetable week 11). Every
submitted file is named with the class and group ID:

| Deliverable | File name |
|---|---|
| Technical report (4–7 sections) | `CH01_Group08_Report.pdf` |
| Slides | `CH01_Group08_Slides.pdf` |
| Video, presentation + demo, 20–30 min | `CH01_Group08_Video.mp4` |

On submission day `main` is tagged `v1.0` and a GitHub Release is created with the report and slide PDFs
attached and a link to the video (videos stay out of git: GitHub rejects files over 100 MB).

AI assistance is recorded in `docs/reference/03-ai-usage.md`, as the syllabus academic integrity policy requires.
