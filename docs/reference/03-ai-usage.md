# AI Usage

**Document version:** 1.8

**Last updated:** 2026-11-08

**Audience:** Every member; the report's references section

The syllabus allows AI tools for supportive purposes only and requires stating the tool and how it was used. This
log records every AI-assisted contribution so the report can cite it.

## 1. Log

Add a row whenever an AI tool produces something that ends up in the repo, the report, the slides or the video.

| Date       | Member | Tool                                     | What it produced or changed                                                                                                    | Human review / changes                                                       |
| ---------- | ------ | ---------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------ | ---------------------------------------------------------------------------- |
| 2026-10-28 | @vutranquangminh | Claude Code (Anthropic, Claude Opus 5.5) | Starter kit (Python, replaced on 2026-10-29): `spark/`, `cassandra/`, `tools/`, `docker-compose.dev.yml`, `Makefile`, CI     | Requirements and scope from the team plan; end-to-end run checked with Docker |
| 2026-10-28 | @vutranquangminh | Claude Code (Anthropic, Claude Opus 5.5) | Repository setup, issues, milestones, PR descriptions                                                                          | Task breakdown from the team plan; cross-checked against the course documents |
| 2026-10-29 | @vutranquangminh | Claude Code (Anthropic, Claude Opus 5.5) | Delivery workflow, issue forms, PR template, label taxonomy, documentation restructure, folder guides                          | Conventions taken from an existing team repository                           |
| 2026-10-29 | @vutranquangminh | Claude Code (Anthropic, Claude Opus 5.5) | Python to Java migration: Maven build, Java Spark framework, `TemplateJob`, `RawToParquet`, unit test, Java sample producer, CI and docs | Language decision by the team; validated with `make test` and `make demo` |
| 2026-10-29 | @vutranquangminh | Claude Code (Anthropic, Claude Opus 5.5) | BR3 in Java: `Br3Baseline`, `Br3MachineHealth`, unit tests, degrading-machine option of the sample producer | Same logic as the reviewed Python version; validated with unit tests and a Docker run |
| 2026-10-29 | @vutranquangminh | Claude Code (Anthropic, Claude Opus 5.5) | BR4 in Java: `Br4MaintenanceLog`, `Br4RepairPlan`, unit tests | Same logic as the reviewed Python version; validated with unit tests and a Docker run |
| 2026-10-29 | @vutranquangminh | Claude Code (Anthropic, Claude Opus 5.5) | Getting started guide, architecture overview, delivery plan, milestone and issue schedule for the 7 Nov team deadline | Deadline and roles set by the team |
| 2026-10-29 | @vutranquangminh | Claude Code (Anthropic, Claude Opus 5.5) | Gold layer: `GoldDaily` star schema job and unit tests | Validated with unit tests and a run on the raw Parquet |
| 2026-10-29 | @vutranquangminh | Claude Code (Anthropic, Claude Opus 5.5) | `make demo-maintenance` scenario and the BR3/BR4 recording plan | Validated by running the scenario |
| 2026-10-29 | @vutranquangminh | Claude Code (Anthropic, Claude Opus 5.5) | Section 3 notes: outline, figures, worked examples, measured numbers (not report text) | Prose of section 3 written by @vutranquangminh |
| 2026-11-02 | Trịnh Hoàng Anh  | Claude Code (Anthropic, Claude Opus 5.5) | LF line endings for container-mounted files (`.gitattributes`), persistent Kafka log volume, `TRIGGER_SECONDS` passthrough | Problem found on a Windows checkout; owner runs `make up`, `make down`, `make up` before the PR is marked ready |
| 2026-11-02 | Trịnh Hoàng Anh  | Claude Code (Anthropic, Claude Opus 5.5) | Simulator module (#3): plant model, plugin interface, `sensor-readings` generator, YAML scenarios, state file, manifest, unit tests, `make sim` | Plant model, scenarios and plugin seam from the team plan and the #15/#24 branches; owner reviews the code and runs `make test` and `make sim` before the PR is marked ready |
| 2026-11-02 | Trịnh Hoàng Anh  | Claude Code (Anthropic, Claude Opus 5.5) | Topic contracts (#4): JSON Schemas of the five topics, `make samples` with example qc/mes/erp/plan records, `ContractTest`, `SchemasContractTest`, contract README | Field list from `Schemas.java` and the #15/#24 branches; owner reviews the schemas with the generator owners before the PR is marked ready |
| 2026-11-02 | Trịnh Hoàng Anh  | Claude Code (Anthropic, Claude Opus 5.5) | Seed (#2): `SeedPrepare` job (machine selection, signal mapping, hour-to-second interpolation, maintenance, summary), `make seed`, simulator `SignalProfile` replay, tests | Seed steps from the team plan; owner reviews the signal mapping and the summary numbers before using them in report section 2 |
| 2026-11-02 | Trịnh Hoàng Anh  | Claude Code (Anthropic, Claude Opus 5.5) | BR1 Live OEE job (#5): `Br1Oee`, its unit and streaming tests, `oee_by_line` columns `planned_seconds` and `qc_total`, reference section | OEE definitions from the team plan; owner reviews the formulas and runs the job on simulator data before the PR is marked ready |
| 2026-11-02 | Trịnh Hoàng Anh  | Claude Code (Anthropic, Claude Opus 5.5) | BR2 machine stop alerts job (#6): `Br2StopAlerts`, its unit and streaming tests, reference section | Stop rules from the team plan; owner reviews the rules and runs the job on the production scenario before the PR is marked ready |
| 2026-11-02 | Trịnh Hoàng Anh  | Claude Code (Anthropic, Claude Opus 5.5) | Correctness check (#7): `CorrectnessCheck` job with BR1/BR2 oracles, `eval/correctness.sh` restart run, tests, results in `eval/results/` | Criteria from the team plan and the #32 evaluation plan; runs A and B executed on Docker; owner reviews the method before citing the results in the report |
| 2026-11-02 | Trịnh Hoàng Anh  | Claude Code (Anthropic, Claude Opus 5.5) | Notes for report sections 1-2 and the member 1 slides and demo (#8): outlines, tables, measured numbers; no report text | Report and slide text written by the owner from these notes; numbers from `make seed`, the contract samples and the #7 runs |
| 2026-11-02 | TV3    | Cline (AI coding assistant)              | Drafted `docs/reference/04-evaluation-plan.md` and navigation for issue #32                                                     | Human/team review and target approval pending in the #32 PR                  |
| 2026-11-03 | Trịnh Hoàng Anh  | Claude Code (Anthropic, Claude Opus 5.5) | Demo stack (#1): `JobGroup` job, `spark/schedule.sh`, demo services in compose, `make demo`/`logs`/`smoke`, README section | Scope and acceptance criteria from issue #1; `make clean && make demo` run on Windows with Docker Desktop |

| 2026-10-29 | Ngô Nhật Thiên | OpenAI Codex | Spring Boot read-only BR1–BR8 API, explicit mock source, Cassandra repository, tests and run documentation in app/backend (APP-02–APP-06) | 40 unit/API/service tests and 7 real Cassandra integration tests passed; 24 live HTTP checks passed; code reviewed against repo CQL; human learning review is asynchronous |
| 2026-11-08 | @thien-nhat | OpenAI Codex | Sync upstream Java 17 framework into personal integration; port BR7/BR8 and supply producer; add real HTTP fixture/load scripts; fix raw material-ID validation and configurable backend port | Automated checks recorded in local evidence; owner/team review pending. No merge into main. |

## 2. Citing It in the Report

Add an entry to the references, for example:

> Anthropic, Claude Code (Claude Opus 5.5), used for repository scaffolding (Spark job framework, Cassandra schema
> scripts, Docker Compose, CI) and project management text. Generated code was reviewed, run and modified by the
> team; business requirement logic, evaluation and report text are the team's own work.

Keep the last sentence true: BR jobs, evaluation and report sections are written by their owners.
