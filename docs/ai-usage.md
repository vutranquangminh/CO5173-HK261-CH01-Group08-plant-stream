# AI usage

The syllabus allows AI tools for supportive purposes only and requires stating the tool and how it was
used. This file records every AI-assisted contribution so the report can cite it. Add a row whenever
you use an AI tool for something that ends up in the repo, the report, the slides or the video.

| Date | Member | Tool | What it produced or changed | Human review / changes |
|---|---|---|---|---|
| 2026-10-28 | TV2 | Claude Code (Anthropic, Claude Opus 5.5) | Repository setup script; starter kit: `spark/common/`, `spark/jobs/template_job.py`, `spark/jobs/raw_to_parquet.py`, `spark/submit.sh`, `cassandra/*.cql`, `cassandra/init.sh`, `docker-compose.dev.yml`, `tools/`, `docs/spark-job-guide.md`, `docs/cassandra-conventions.md` | Requirements and scope from the team plan; end-to-end run checked with Docker |
| 2026-10-28 | TV2 | Claude Code (Anthropic, Claude Opus 5.5) | README, English translation of the repo, PR template, issues #1-#28 and #31-#32, milestones, PR descriptions | Task breakdown taken from the team plan; cross-checked against the course documents |
| 2026-10-28 | TV2 | Claude Code (Anthropic, Claude Opus 5.5) | `Makefile`, CI workflow, CODEOWNERS, folder READMEs (`contracts/`, `simulator/`, `app/`, `eval/`, `report/`), this file | |

## How to cite in the report

Add an entry to the references, for example:

> Anthropic, Claude Code (Claude Opus 5.5), used for repository scaffolding (Spark job framework, Cassandra
> schema scripts, Docker Compose, CI) and project management text. Generated code was reviewed, run and
> modified by the team; business requirement logic, evaluation and report text are the team's own work.

Keep the last sentence true: BR jobs, evaluation and report sections should be written by their owners.
