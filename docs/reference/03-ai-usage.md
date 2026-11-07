# AI Usage

**Document version:** 1.8

**Last updated:** 2026-10-29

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
| 2026-10-29 | @vutranquangminh | Claude Code (Anthropic, Claude Opus 5.5) | Python to Java migration: Maven build, Java Spark framework, `TemplateJob`, `RawToParquet`, unit test, Java sample producer, CI and docs | Language decision by the team; validated with `make test` and `make demo`     |
| 2026-10-29 | @vutranquangminh | Claude Code (Anthropic, Claude Opus 5.5) | BR3 in Java: `Br3Baseline`, `Br3MachineHealth`, unit tests, degrading-machine option of the sample producer | Same logic as the reviewed Python version; validated with unit tests and a Docker run |
| 2026-10-29 | @vutranquangminh | Claude Code (Anthropic, Claude Opus 5.5) | BR4 in Java: `Br4MaintenanceLog`, `Br4RepairPlan`, unit tests | Same logic as the reviewed Python version; validated with unit tests and a Docker run |
| 2026-10-29 | @vutranquangminh | Claude Code (Anthropic, Claude Opus 5.5) | Getting started guide, architecture overview, delivery plan, milestone and issue schedule for the 7 Nov team deadline | Deadline and roles set by the team |
| 2026-10-29 | @vutranquangminh | Claude Code (Anthropic, Claude Opus 5.5) | Gold layer: `GoldDaily` star schema job and unit tests | Validated with unit tests and a run on the raw Parquet |
| 2026-10-29 | @vutranquangminh | Claude Code (Anthropic, Claude Opus 5.5) | `make demo-maintenance` scenario and the BR3/BR4 recording plan | Validated by running the scenario |
| 2026-10-29 | @vutranquangminh | Claude Code (Anthropic, Claude Opus 5.5) | Section 3 notes: outline, figures, worked examples, measured numbers (not report text) | Prose of section 3 written by @vutranquangminh |

## 2. Citing It in the Report

Add an entry to the references, for example:

> Anthropic, Claude Code (Claude Opus 5.5), used for repository scaffolding (Spark job framework, Cassandra schema
> scripts, Docker Compose, CI) and project management text. Generated code was reviewed, run and modified by the
> team; business requirement logic, evaluation and report text are the team's own work.

Keep the last sentence true: BR jobs, evaluation and report sections are written by their owners.
