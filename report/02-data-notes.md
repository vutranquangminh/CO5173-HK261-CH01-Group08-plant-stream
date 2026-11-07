# Section 2 Notes: Data Sources and Data Characteristics

**Document version:** 1.0

**Last updated:** 2026-11-02

**Audience:** Trịnh Hoàng Anh writing section 2 (#8); @thien-nhat assembling the report (#28)

Material for drafting section 2: outline, measured numbers, tables and figures to draw. These are notes, not report
text; the section is written by its owner (syllabus academic integrity policy, `docs/reference/03-ai-usage.md`).
Numbers come from `data/seed/summary.json` (`make seed`), `contracts/samples/`, the simulator manifests and the raw
Parquet of the correctness runs (#7), all measured on 2026-11-02.

## 1. Outline Against the Rubric

The project description asks to "present the expected data sources and data characteristics that should be
considered when implementing data engineering". The point of the section: every characteristic listed here leads to
a design decision in section 3.

| Subsection                             | Content                                                          | Material below |
| -------------------------------------- | ---------------------------------------------------------------- | -------------- |
| 2.1 Data sources                       | A real dataset for the signals, a simulator for the plant        | 2              |
| 2.2 The Azure Predictive Maintenance dataset | Files, size, signals, failures; the pre-failure signature  | 3              |
| 2.3 From PdM to the plant (seed)       | Machine selection, signal mapping, hour-to-second interpolation  | 4              |
| 2.4 Streaming data: the five topics    | Contract, keys, rates, record sizes, daily volume                | 5              |
| 2.5 Characteristics that shape the engineering | Event time, order, counters, series lines, sequence numbers | 6           |
| 2.6 Limitations                        | What the data does not show                                      | 7              |

## 2. Data Sources (2.1)

| Source                                       | What it gives                                               | How it is used                                     |
| -------------------------------------------- | ----------------------------------------------------------- | -------------------------------------------------- |
| Microsoft Azure Predictive Maintenance (Kaggle) | One year of hourly telemetry, failures and maintenance of 100 machines | Shape and noise of the machine signals; maintenance history (BR4); justification of the degradation scenario |
| Plant simulator (`simulator/`, #3)           | The plant itself: 3 lines x 4 machines, one record per machine per second, scripted events | Streams the five topics into Kafka, as the PLCs, camera, MES and ERP would |

Points to write:

- Why both: no public dataset has a bottling line with sensors, camera, MES and ERP on one clock. The real dataset
  gives realistic signals and failure behaviour; the simulator gives volume, velocity and reproducible demo stories.
- Link: Kaggle `arnabbiswas1/microsoft-azure-predictive-maintenance` (sign-in needed). The original Azure blob links
  in older references no longer resolve; say so in a footnote.

## 3. The Azure PdM Dataset (2.2)

| File                 | Rows    | Content                                                   |
| -------------------- | ------- | --------------------------------------------------------- |
| `PdM_telemetry.csv`  | 876,100 | `datetime, machineID, volt, rotate, pressure, vibration`  |
| `PdM_failures.csv`   | 761     | `datetime, machineID, failure` (comp1-comp4)              |
| `PdM_maint.csv`      | 3,286   | `datetime, machineID, comp` (2014-06 to 2016-01)          |
| `PdM_errors.csv`     | 3,919   | `datetime, machineID, errorID` (error1-error5)            |
| `PdM_machines.csv`   | 100     | `machineID, model, age`                                   |

- **Telemetry:** 100 machines x 8,761 hours, from 2015-01-01 06:00 to 2016-01-01 06:00, hourly; 77 MB of CSV.
- **Signals over the whole year:**

  | Signal    | Mean   | Std   | Min    | Max    |
  | --------- | ------ | ----- | ------ | ------ |
  | volt      | 170.78 | 15.51 | 97.33  | 255.12 |
  | rotate    | 446.61 | 52.67 | 138.43 | 695.02 |
  | pressure  | 100.86 | 11.05 | 51.24  | 185.95 |
  | vibration | 40.39  | 5.37  | 14.88  | 76.79  |

- **Machines:** model1 16, model2 17, model3 35, model4 32; age 0 to 20 years, mean 11.3.
- **Failures by component:** comp1 192, comp2 259, comp3 131, comp4 179.
- **Maintenance by component:** comp1 804, comp2 863, comp3 808, comp4 811.
- **Errors:** error1 1,010, error2 988, error3 838, error4 727, error5 356.

**Pre-failure signature** (the main finding to show; mean z-score of each signal in the 24 hours before each kind
of failure, all 100 machines, z per machine over the year):

| Failure | Failures | volt      | rotate    | pressure  | vibration |
| ------- | -------- | --------- | --------- | --------- | --------- |
| comp1   | 192      | **+1.29** | -0.07     | +0.06     | +0.02     |
| comp2   | 259      | +0.02     | **-1.47** | +0.06     | +0.08     |
| comp3   | 131      | +0.05     | -0.06     | **+2.11** | +0.00     |
| comp4   | 179      | +0.00     | -0.09     | +0.02     | **+1.80** |

What to say: each component fails after a drift of exactly one signal during the previous day. This is why
BR3 scores health from the z-scores of the signals against a baseline, and why the maintenance demo uses a gradual
vibration rise (the comp4 pattern).

Figure 2.1 (to draw): grouped bars of the table above, one group per failure, one bar per signal.

## 4. From PdM to the Plant: the Seed (2.3)

The Spark job `seed_prepare` (`make seed`, #2) turns the dataset into the signals of the simulated plant:

1. **Machine selection:** the 12 PdM machines with the most failures (12 to 19 each) become `L1-MIXER` ..
   `L3-LABELER`; mapping and normal day per machine are in `data/seed/summary.json` (`mapping.machines`).
2. **Normal day:** for each machine, the first full day with no failure within 7 days on either side.
3. **Signal mapping:** z-score per PdM machine, then plant units:

   | Plant signal | PdM source | Unit | Running mean | Per-second sd | Note                               |
   | ------------ | ---------- | ---- | ------------ | ------------- | ---------------------------------- |
   | vibration    | vibration  | mm/s | 0.45         | 0.03          |                                    |
   | temp         | rotate     | °C   | 55           | 1.5           | PdM has no temperature; load proxy |
   | pressure     | pressure   | bar  | 3.2          | 0.1           | Fill pressure on the FILLER        |
   | current      | volt       | A    | 12           | 0.6           |                                    |

4. **Hour to second:** `value(t) = mean + 0.5 x sd x z(t) + sd x noise`. `z(t)` is the hourly z-score
   interpolated linearly; the noise is a hash of machine and second, so every run writes the same values. The PdM
   shape is kept smaller than the noise (factor 0.5), so a healthy minute stays near its baseline.
5. **Outputs:**

   | Output                        | Size                         | Used by                            |
   | ----------------------------- | ---------------------------- | ---------------------------------- |
   | `seed.parquet`                | 1,036,800 rows (12 x 86,400 s), 6.1 MB | BR3 baseline (`SEED_PATH`) |
   | `profile/*.csv.gz`            | same values, 11 MB           | The simulator replays them         |
   | `maintenance.csv`             | 393 rows, dates moved 3,958 days later | BR4 (`MAINT_PATH`)       |
   | `summary.json`                | the numbers of this section  | Report                             |

6. **Check against BR3:** with the BR3 formula (health = 100 - 10 x the largest |z| of the minute averages of
   vibration, temp and current), the healthy minutes of the seed score median 95.3, 5th percentile 90.8,
   95th percentile 98.2, minimum 84.1. A degrading machine in the maintenance scenario falls to about 50.

Figure 2.2 (to draw): the seed pipeline (5 CSVs, select 12, normal day, z-score, map, interpolate, 4 outputs).

## 5. Streaming Data: the Five Topics (2.4)

The contract is `contracts/` (#4): one JSON Schema per topic; every record has `ts` (event time, ISO-8601 with
milliseconds and `+07:00`) and `seq_no` (1, 2, 3, ... per key).

| Topic             | Kafka key    | Partitions | Rate at 3 lines            | Avg record (JSON) | Records per day | Per day     |
| ----------------- | ------------ | ---------- | -------------------------- | ----------------- | --------------- | ----------- |
| `sensor-readings` | `machine_id` | 12         | 12 /s (1 per machine)      | 185 B             | 1,036,800       | ~192 MB     |
| `qc-results`      | `line`       | 3          | ~28.5 /s (1 per bottle)    | 144 B             | ~2,462,400      | ~355 MB     |
| `mes-batches`     | `batch_id`   | 3          | 2 per batch                | 336 B             | depends on batch length (#15) | < 3 MB |
| `erp-inventory`   | `material`   | 1          | 3 materials per snapshot   | 156 B             | depends on #24  | < 1 MB      |
| `production-plan` | `line`       | 1          | 3 lines x 3 shifts per day | 148 B             | ~9 plus updates | negligible  |

- **Totals:** about 3.5 million records and 0.55 GB of JSON a day at 3 lines; ten times that at 30 lines (120
  machines), the largest throughput run.
- **Comparison with the presentation:** 200 sensors x 1 reading/s = 17 million readings a day. One
  `sensor-readings` record carries 6 measurements (state, counter, 4 signals), so 12 machines give 72
  measurements/s, about 6.2 million a day.
- **Variety:** time series (sensors), one event per item (QC), state changes with nested lists (MES batches with
  their material lots), snapshots (stock), and plans that replace earlier ones (`production-plan`).
- **Storage size, measured:** 14,400 `sensor-readings` records take 600,737 bytes as Parquet (41.7 B per record,
  with Kafka metadata), against 185 B as JSON: 4.4 times smaller. They are spread over 18 files: raw Parquet makes
  small files, which is why the raw writer flushes once a minute.

## 6. Characteristics That Shape the Engineering (2.5)

Each row is one sentence in the report, with the decision of section 3 it leads to.

| Characteristic                                   | Consequence for the design                                                              |
| ------------------------------------------------ | --------------------------------------------------------------------------------------- |
| Event time is in the record (`ts`), not the arrival time | Windows on `ts`; watermark of 30 s for late records                             |
| Order matters only per machine (states, counters) | Kafka key `machine_id`, 12 partitions; parallelism without losing order               |
| `bottle_count` is cumulative and never decreases | A lost record does not lose bottles; per-minute bottles are differences, and the window boundary needs care (BR1 counts the reading just before each minute) |
| Lines are series without buffers                 | A stopped machine's neighbours report RUN with a still counter; BR2 keeps its state per line, not per machine |
| Every record has `seq_no` per key                | Loss and duplicates are countable end to end (correctness, #7)                          |
| The producer is idempotent                       | A retried send is never stored twice; duplicates can only come from processing          |
| Restarts happen                                  | The simulator saves `seq_no` and counters; Spark resumes from checkpoints; Cassandra upserts |
| Mixed rates (12/s to a few per day)              | Topics sized per rate (12, 3, 3, 1, 1 partitions)                                        |
| Readings from 4 machines make one line second    | BR1 and BR2 aggregate per line, so all machines of a second must be in                   |

Evidence to cite in section 5 (correctness, #7, `eval/results/`): after a stream was killed and restarted, 7,200 of
7,200 records arrived with no loss or duplicate, and BR1 and BR2 matched an offline recomputation exactly, for both
solutions A and B.

## 7. Limitations (2.6)

- PdM is hourly; the per-second signal is an interpolation plus noise, not measured.
- PdM has no temperature or motor current: rotation and voltage stand in for them.
- PdM dates are 2015; the maintenance history is moved to the last year so BR4's "days since maintenance" makes
  sense.
- The camera result is simulated; no images are processed.
- One product, constant rated speed (10 bottles/s per line).
- The 12 machines with the most failures are not a random sample; they were chosen to have failure behaviour.

## 8. Figures and Tables Checklist

| Item                                       | Source                                         |
| ------------------------------------------ | ---------------------------------------------- |
| Table 2.1 Data sources                     | Section 2                                      |
| Table 2.2 PdM files and statistics         | Section 3                                      |
| Figure 2.1 Pre-failure signature           | Section 3, `summary.json` `pre_failure_mean_z_24h` |
| Figure 2.2 Seed pipeline                   | Section 4                                      |
| Table 2.3 Signal mapping                   | Section 4                                      |
| Table 2.4 Topics, rates and volume         | Section 5                                      |
| Table 2.5 Characteristics and consequences | Section 6                                      |
