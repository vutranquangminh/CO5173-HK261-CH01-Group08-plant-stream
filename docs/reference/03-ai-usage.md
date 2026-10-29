# AI Usage

**Document version:** 1.1

**Last updated:** 2026-10-29

**Audience:** Every member; the report's references section

The syllabus allows AI tools for supportive purposes only and requires stating the tool and how it was used. This
log records every AI-assisted contribution so the report can cite it.

## 1. Log

Add a row whenever an AI tool produces something that ends up in the repo, the report, the slides or the video.

| Date       | Member | Tool                                     | What it produced or changed                                                                                                    | Human review / changes                                                       |
| ---------- | ------ | ---------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------ | ---------------------------------------------------------------------------- |
| 2026-10-28 | TV2    | Claude Code (Anthropic, Claude Opus 5.5) | Starter kit: `spark/`, `cassandra/`, `tools/`, `docker-compose.dev.yml`, `Makefile`, CI workflow                               | Requirements and scope from the team plan; end-to-end run checked with Docker |
| 2026-10-28 | TV2    | Claude Code (Anthropic, Claude Opus 5.5) | Repository setup, issues, milestones, PR descriptions                                                                          | Task breakdown from the team plan; cross-checked against the course documents |
| 2026-10-29 | TV2    | Claude Code (Anthropic, Claude Opus 5.5) | Delivery workflow, issue forms, PR template, label taxonomy, documentation restructure, folder guides                          | Conventions taken from an existing team repository                           |
| 2026-10-29 | Ngô Nhật Thiên | OpenAI Codex | API contract for BR1–BR8 in `docs/api-contract.md` (APP-01) | Owner approved APP-01; examples checked against local CQL; no business API implemented |
| 2026-10-29 | Ngô Nhật Thiên | OpenAI Codex | Spring Boot read-only BR1–BR8 API, explicit mock source, Cassandra repository, tests and run documentation in app/backend (APP-02–APP-06) | 40 unit/API/service tests and 7 real Cassandra integration tests passed; 24 live HTTP checks passed; code reviewed against repo CQL; human learning review is asynchronous |

## 2. Citing It in the Report

Add an entry to the references, for example:

> Anthropic, Claude Code (Claude Opus 5.5), used for repository scaffolding (Spark job framework, Cassandra schema
> scripts, Docker Compose, CI) and project management text. Generated code was reviewed, run and modified by the
> team; business requirement logic, evaluation and report text are the team's own work.

Keep the last sentence true: BR jobs, evaluation and report sections are written by their owners.
