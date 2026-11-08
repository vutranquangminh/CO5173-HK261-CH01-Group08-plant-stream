# Delivery Plan

**Document version:** 1.0

**Last updated:** 2026-10-29

**Audience:** Every Group 8 member

The team deadline is **Saturday 7 Nov 2026**: code, report, slides and video finished. 8-12 Nov is buffer for
fixes and review; the official submission is **Friday 13 Nov 2026** (timetable week 11). Issues and milestones on
GitHub are the source of truth; this page explains the order and the dependencies.

## 1. Milestones

| Milestone                        | Due         | Exit criterion                                                                   |
| -------------------------------- | ----------- | -------------------------------------------------------------------------------- |
| M1 Foundations                   | Sun 1 Nov   | Java build merged; contracts, simulator core, app skeleton, evaluation plan; sensor data on a chart in the app |
| M2 Business requirements         | Wed 4 Nov   | Generators by Mon 2 Nov; every BR job, table, page and unit test; Gold layer     |
| M3 Integration and solution B    | Thu 5 Nov   | All 8 BRs in one app with the full demo stack; solution B scheduled              |
| M4 Evaluation and report         | Fri 6 Nov   | Measurements for A and B; every report section drafted                           |
| M5 Team deadline                 | **Sat 7 Nov** | Final report, slides and 20-30 minute video                                    |

## 2. Work per Member

| Owner             | M1 (Sun 1 Nov)                         | M2 (Wed 4 Nov)                                   | M3 (Thu 5 Nov)              | M4-M5 (Fri 6 - Sat 7 Nov)                         |
| ----------------- | -------------------------------------- | ------------------------------------------------ | --------------------------- | ------------------------------------------------- |
| Trịnh Hoàng Anh   | #4 contracts, #3 simulator, #2 seed, #1 demo stack | #5 BR1, #6 BR2                       | #1 full stack with schedulers | #7 correctness, #8 report sections 1-2          |
| @vutranquangminh  | #44 Java migration (PR #45), #48 these docs | #12 BR3 (PR #46), #13 BR4 (PR #47), #31 Gold | Maintenance page polish     | #14 report section 3                              |
| @banhca02         | #32 evaluation plan                    | #15 generators (Mon 2 Nov), #16 BR5, #17 BR6     | #18 solution B              | #19 benchmark, #20 A vs B, #21 report section 5   |
| @thien-nhat       | #22 app skeleton                       | #24 generators (Mon 2 Nov), #25 BR7, #26 BR8     | #23 UI design, #27 integration | #28 report sections 4 and 6, slides, video     |

## 3. Critical Path

```mermaid
flowchart LR
  mig["#45 Java build"] --> sim["#4 contracts<br/>#3 simulator"]
  mig --> app["#22 app skeleton"]
  sim --> gen["#15, #24 generators<br/>Mon 2 Nov"]
  gen --> brs["BR jobs and pages<br/>Wed 4 Nov"]
  app --> brs
  brs --> integ["#27 integration<br/>#18 solution B<br/>Thu 5 Nov"]
  plan["#32 evaluation plan"] --> eval["#7, #19, #20 measurements<br/>Fri 6 Nov"]
  integ --> eval
  eval --> report["#21, #14, #8 sections"]
  report --> final["#28 report, slides, video<br/>Sat 7 Nov"]
```

Blocking items, in order: the Java migration PR (#45) must merge first; the contracts (#4) and simulator (#3) block
every generator and BR; the app skeleton (#22) blocks every page; the evaluation plan (#32) blocks the measurements.

## 4. Working Rhythm

- **Daily sync** (suggested 21:00, 15 minutes): yesterday, today, blockers. Update the issue `status:` label after it.
- **Reviews within 12 hours.** Every PR needs one approval; merge in stack order (#45, then #46, then #47).
- **Small PRs:** one issue per PR, opened as a draft early, marked ready when validation passes.
- **Blocked for more than half a day:** label the issue `status: blocked`, say why, and raise it at the sync.

## 5. Definition of Done for a BR

1. The Spark job is registered in `Main.JOBS`, with a unit test of `transform()` (or the batch logic).
2. The Cassandra table is in `cassandra/tables.cql` and the job writes it in both keyspaces.
3. The page or alert shows the result in the web app and refreshes every 2 seconds.
4. A demo scenario (simulator YAML or `make sample` options) shows the BR reacting.
5. The PR is merged with CI green, the issue's acceptance criteria are checked, and AI assistance is logged in
   `docs/reference/03-ai-usage.md`.

## 6. Risks

| Risk                                                         | Impact                                   | Mitigation                                                                      |
| ------------------------------------------------------------ | ---------------------------------------- | ------------------------------------------------------------------------------- |
| Trịnh Hoàng Anh has no GitHub account yet and owns #1-#8     | Contracts and simulator block everyone   | Get the account on Fri 30 Oct; if M1 slips, agree a co-owner for #3 and #4 at the sync |
| Java and Spark are new to some members                       | Slower BR jobs                           | Copy `TemplateJob` and its test; ask in the PR early (draft)                    |
| Spring Boot pages for four owners                            | Pages late or inconsistent               | Skeleton with one example view by Sun 1 Nov; owners copy it                     |
| Compressed schedule (4 days for M2-M4)                       | Report and video squeezed                | Draft report sections in parallel with M2; record demo clips as BRs land        |
| BR4 slope is noisy with minutes of history                   | Wrong repair suggestions in a short demo | Run the demo with `SLOPE_FULL=50` (see `docs/reference/01-spark-jobs.md`)       |
| Docker memory on laptops                                     | Stack crashes during the demo            | 6 GB or more for Docker Desktop; rehearse the demo on the recording machine     |
