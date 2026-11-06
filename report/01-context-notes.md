# Section 1 Notes: Context, Stakeholders and Business Requirements

**Document version:** 1.0

**Last updated:** 2026-11-02

**Audience:** Trịnh Hoàng Anh writing section 1 (#8); @thien-nhat assembling the report (#28)

Material for drafting section 1: outline, facts, tables and figures to draw. These are notes, not report text; the
section is written by its owner (syllabus academic integrity policy, `docs/reference/03-ai-usage.md`).

## 1. Outline Against the Rubric

The project description asks section 1 to "introduce the context of the project topic" and "introduce stakeholders
(especially users), along with business requirements and data usage needs". Application content is 4/10 of the
report (less than 10 % of the required content missing for full marks); the structure criterion wants every section
to have a clear internal structure.

| Subsection                   | Content                                                              | Material below |
| ---------------------------- | -------------------------------------------------------------------- | -------------- |
| 1.1 Context                  | The plant, its process, where data comes from, what goes wrong       | 2              |
| 1.2 Stakeholders and users   | Four user groups and the decisions they take; secondary stakeholders | 3              |
| 1.3 Business requirements    | The 8 BRs (2 x 4 members), question answered, demo                   | 4              |
| 1.4 Data usage needs         | Freshness, granularity, history and interaction per user group       | 5              |
| 1.5 Scope and assumptions    | What the project builds and what it simulates                        | 6              |

## 2. Context (1.1)

Facts from the group presentation (`docs/course/Modern_Applications_in_Manufacturing_v3.pptx`, slides 3-4):

- **The plant:** a beverage bottling plant. Process: water and syrup, carbonation, filling and capping, labeling,
  packaging, warehouse.
- **Data sources:** PLC sensors on the machines, vision cameras for inspection, MES (batches) and ERP/WMS
  (materials, stock, plans).
- **Line speed:** 36,000 bottles/hour, that is 10 bottles every second per line.
- **Volume:** about 17 million sensor readings a day (200 sensors x 1 reading/second). Variety: time series,
  images, records.
- **Four pains:**
  1. Late visibility: KPIs arrive at the end of the shift.
  2. Reactive maintenance: machines are fixed after they break.
  3. Manual inspection: people cannot check 10 bottles per second.
  4. Disconnected inventory: materials run out or expire.
- **Cost of downtime:** 11 % of revenue lost to unplanned downtime by Fortune Global 500 companies, about
  $39,000 per hour in an FMCG plant (Siemens, *The True Cost of Downtime 2022*; reference [1] of the
  presentation).

Points to write in your own words:

- Why the four pains are data problems: the data exists but arrives late, is not joined, or is not computed.
- The common need: streaming data from many sources must become KPIs and alerts within seconds for the floor, and
  hourly or daily plans for maintenance and supply.
- The project goal in one sentence: a streaming data platform for one bottling plant serving 8 business
  requirements to 4 user groups.

Figure 1.1 (to draw): the process line with the data source under each step (PLC under every machine, camera after
the labeler, MES per batch, ERP for materials).

## 3. Stakeholders and Users (1.2)

| User group           | Role on the floor                                | Decisions supported                                   | Time horizon       | Page        |
| -------------------- | ------------------------------------------------ | ----------------------------------------------------- | ------------------ | ----------- |
| Production manager   | Runs the shift on the three lines                | Which line to look at now; react to a stop or a jam   | Seconds to minutes | Production  |
| Maintenance engineer | Keeps 12 machines running                        | Which machine to repair first, at which planned stop  | Hours to days      | Maintenance |
| QA staff             | Releases batches; handles complaints             | Hold a batch; find the lots and machine conditions    | Minutes to days    | QA          |
| Supply planner       | Orders bottles, caps, labels                     | When to reorder each material, how much               | Hours to days      | Supply      |

Secondary stakeholders (one line each in the report):

- Plant management: OEE trend as the plant KPI.
- IT and data team: operates the platform; Kafka, Spark, Cassandra.
- Owners of the source systems: PLC/SCADA (sensors), MES (batches), ERP (stock, plans). They provide the data; in
  the project the simulator stands in for them.

Figure 1.2 (to draw): the four user groups around the platform, each with its two BRs (slide 15 of the
presentation already has this layout).

## 4. Business Requirements (1.3)

| BR  | User group           | Question it answers                                         | Input topics                                   | Output (Cassandra)             | Freshness needed       |
| --- | -------------------- | ----------------------------------------------------------- | ---------------------------------------------- | ------------------------------ | ---------------------- |
| BR1 | Production manager   | How well is each line running right now (OEE = A x P x Q)?  | sensor-readings, qc-results                    | `oee_by_line`                  | Per minute, seconds late |
| BR2 | Production manager   | Which machine stopped, or which line produces nothing?      | sensor-readings                                | `alerts`                       | Within 5 seconds       |
| BR3 | Maintenance engineer | How healthy is each machine compared with its baseline?     | sensor-readings, seed baseline                 | `machine_health`               | Per minute             |
| BR4 | Maintenance engineer | Which machine to repair first, and when?                    | machine_health, maintenance history            | `repair_plan`                  | Hourly                 |
| BR5 | QA staff             | Is the defect rate of a line too high, and which bottles?   | qc-results                                     | `defect_rate`, `defective_bottles`, `alerts` | Per minute |
| BR6 | QA staff             | Which lots, machines and conditions made a bad batch?       | mes-batches, qc-results, sensor-readings       | `batch_trace`                  | When the batch ends    |
| BR7 | Supply planner       | Will a material run short in the next 8 hours?              | erp-inventory, production-plan, sensor-readings | `inventory_now`, `alerts`     | Per minute             |
| BR8 | Supply planner       | How much will we consume in the next 3 days; reorder when?  | erp-inventory, production-plan                 | `material_forecast`            | Hourly                 |

Definitions of your two BRs, to state precisely in the report (they match `docs/reference/01-spark-jobs.md`):

- **BR1 OEE per line and minute:**
  - Availability = run seconds / planned seconds. A second counts as stopped when any machine of the line is in
    STOP, because the line is a series.
  - Performance = bottles that left the line / (10 bottles/s x run seconds).
  - Quality = OK bottles / inspected bottles.
  - OEE = A x P x Q.
  - Which loss shows where: a stop costs availability, a silent jam or slow running costs performance, defects cost
    quality.
- **BR2 alerts:**
  - `MACHINE_STOP` when a machine goes from RUN to STOP; `MACHINE_RESUME` with the stop duration.
  - `LINE_STALL` when every machine reports RUN but no bottle left the line for more than 10 seconds (a jam the
    machine states do not show).
  - The 5-second target comes from the presentation: "speed drops, supervisor alerted in seconds" (slide 6).

How each BR is demoed (scenario files in `simulator/scenarios/`, issue #3):

| Story (team plan)              | Scenario event                                  | BRs that react |
| ------------------------------ | ----------------------------------------------- | -------------- |
| Machine stop                   | `L1-FILLER` stops for 45 s; line L2 jams 20 s   | BR1, BR2       |
| Vibration rises over time      | `L3-MIXER` degrades by 0.002 per second         | BR3, BR4       |
| Defects rise                   | `L2-FILLER` pressure -0.8 bar, defect multiplier 5 | BR5, BR6    |
| Material shortage              | Receipts cut                                    | BR7, BR8       |

## 5. Data Usage Needs (1.4)

This subsection links the users to the UI rubric ("considers user characteristics"; 2/10) and to the data
engineering choices in section 3.

| User group           | How they look at the data                     | Freshness            | Granularity            | History            | Interaction          |
| -------------------- | --------------------------------------------- | -------------------- | ---------------------- | ------------------ | -------------------- |
| Production manager   | At a glance, on a screen next to the line     | Seconds              | Line, minute           | Last 60 minutes    | Gauges, alert banner |
| Maintenance engineer | Trends, at the desk                           | Minutes              | Machine, minute        | 24 hours and more  | Trend charts, ranked list |
| QA staff             | Look-up of one batch or bottle                | Minutes              | Bottle, batch          | Days               | Search by `batch_id` |
| Supply planner       | Tables of numbers, planning ahead             | Hours                | Material, day          | 7 days and more    | Tables, forecast chart |

Consequences to state (one sentence each; section 3 explains the how):

- Seconds-level freshness for BR1 and BR2 needs stream processing (solution A); hourly needs (BR4, BR8) also work
  in batch (solution B). The A versus B comparison measures exactly this.
- Every BR reads one partition of one Cassandra table, so the page loads in under 2 seconds (effectiveness target).
- One record per machine per second, joined by line and minute, means event time and late data matter (section 2).

## 6. Scope and Assumptions (1.5)

- Three lines with four machines each (MIXER, FILLER, CAPPER, LABELER), one product (`WATER_500ML`), three shifts
  (A 00-08, B 08-16, C 16-24).
- The plant is simulated; machine signals come from a real dataset (Azure Predictive Maintenance, section 2).
- No vision model: the camera's result per bottle is simulated (`qc-results`).
- No MQTT layer: the simulator writes to Kafka directly; MQTT is mentioned as the edge layer of a real plant.
- Throughput runs scale the plant to 48 and 120 machines (`--lines 12`, `--lines 30`).

## 7. Figures and Tables Checklist

| Item                                       | Source                                                     |
| ------------------------------------------ | ---------------------------------------------------------- |
| Figure 1.1 Process and data sources        | Presentation slide 3; redraw with the four machine types   |
| Figure 1.2 User groups and BRs             | Presentation slide 15                                      |
| Table 1.1 Stakeholders                     | Section 3 above                                            |
| Table 1.2 The 8 BRs                        | Section 4 above; owners check their row                    |
| Table 1.3 Data usage needs                 | Section 5 above                                            |

Ask each BR owner to confirm the "question it answers" and "freshness" of their row before the report is assembled.
