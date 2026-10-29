# AI Usage

**Document version:** 1.3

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
| 2026-10-29 | TV2    | Claude Code (Anthropic, Claude Opus 5.5) | BR3 jobs `br3_baseline.py`, `br3_machine_health.py`; degrading-machine option of the sample producer                           | Validated with a Docker run of the degradation scenario                       |
| 2026-10-29 | TV2    | Claude Code (Anthropic, Claude Opus 5.5) | BR4 jobs `br4_maintenance_log.py`, `br4_repair_plan.py`; batch Cassandra writer                                                | Validated with a Docker run on BR3 output and a maintenance fixture            |

## 2. Citing It in the Report

Add an entry to the references, for example:

> Anthropic, Claude Code (Claude Opus 5.5), used for repository scaffolding (Spark job framework, Cassandra schema
> scripts, Docker Compose, CI) and project management text. Generated code was reviewed, run and modified by the
> team; business requirement logic, evaluation and report text are the team's own work.

Keep the last sentence true: BR jobs, evaluation and report sections are written by their owners.
