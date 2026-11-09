# Documentation Index

**Document version:** 1.1

**Last updated:** 2026-10-29

**Audience:** Every Group 8 member, reviewers and graders

plant-stream keeps durable knowledge in `docs/`, delivery evidence in GitHub issues and pull requests, and the
report in `report/`. When prose conflicts with the code, verify the code, then correct the prose.

## 1. Structure

| Directory          | Content                                                                    |
| ------------------ | -------------------------------------------------------------------------- |
| `docs/onboarding/` | How the team works: issues, branches, commits, pull requests, review       |
| `docs/reference/`  | Durable technical references: Spark jobs, Cassandra data model, AI usage   |
| `docs/course/`     | Course documents: syllabus, project requirements, timetable, presentation |

## 2. Documents

| Document                                                                         | Read when                                        |
| -------------------------------------------------------------------------------- | ------------------------------------------------ |
| [`onboarding/01-reviewable-delivery.md`](onboarding/01-reviewable-delivery.md)   | Before your first issue, branch or PR            |
| [`onboarding/02-getting-started.md`](onboarding/02-getting-started.md)           | Setting up a machine; first `make demo`          |
| [`onboarding/03-delivery-plan.md`](onboarding/03-delivery-plan.md)               | Checking owners, dates and dependencies          |
| [`reference/00-architecture.md`](reference/00-architecture.md)                   | Understanding how the components fit together   |
| [`reference/01-spark-jobs.md`](reference/01-spark-jobs.md)                       | Writing or running a Spark job                   |
| [`reference/02-cassandra-data-model.md`](reference/02-cassandra-data-model.md)   | Adding or reading a Cassandra table              |
| [`reference/03-ai-usage.md`](reference/03-ai-usage.md)                           | After using an AI tool; when writing references |
| [`reference/04-evaluation-plan.md`](reference/04-evaluation-plan.md)             | Before correctness checks, benchmarks or A/B experiments |
| [`reference/06-dashboard-sse.md`](reference/06-dashboard-sse.md)                 | Running live dashboard streams and inspecting Cassandra history |
| [`course/README.md`](course/README.md)                                           | Checking requirements, rubric or deadlines       |

Folder guides live next to the code: `contracts/`, `simulator/`, `app/`, `eval/`, `report/`.

## 3. Writing Conventions

- File names: `NN-kebab-case.md`, numbered in reading order inside each directory.
- Every document starts with its title, document version, last updated date and audience.
- Sections are numbered (`## 1. ...`); tables use aligned Markdown.
- Paths and commands are written in backticks and must resolve in the repository.
