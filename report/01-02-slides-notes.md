# Slides and Video Notes: Context, BRs and Data (member 1)

**Document version:** 1.0

**Last updated:** 2026-11-02

**Audience:** Trịnh Hoàng Anh preparing the slides and video part (#8); @thien-nhat assembling the deck and video (#28)

Slide plan, talking points and the BR1/BR2 demo script. These are notes, not slide text; the slides and the
narration are made by their owner (syllabus academic integrity policy, `docs/reference/03-ai-usage.md`).

## 1. Constraints From the Rubric

- The project video is 20-30 minutes, presentation and demo together; with four members, about 6 minutes each.
- Video content is scored on consistency with the slides (85-100 % for full marks): say what the slides show, in
  their order.
- The whole deck has 4-7 sections; these slides are the deck's first two sections (context and BRs, data).
- Slide content wants illustrative examples: use the real numbers below, not general statements.

## 2. Slide Plan (about 3.5 minutes)

| #   | Title (suggested)                     | Show                                                                 | Say (points)                                           | Time  |
| --- | ------------------------------------- | -------------------------------------------------------------------- | ------------------------------------------------------ | ----- |
| 1   | A bottling plant that runs on data    | Process line with a data source under each step (Figure 1.1)         | 36,000 bottles/h = 10 per second; PLC, camera, MES, ERP | 30 s  |
| 2   | Where it hurts                         | The four pains; 11 % revenue lost, ~$39,000/h of downtime            | Late, reactive, manual, disconnected: all data problems | 30 s  |
| 3   | Four user groups, eight BRs            | Figure 1.2 (users around the platform, two BRs each)                 | Who decides what, and how fast (seconds to days)        | 40 s  |
| 4   | What each user needs from the data     | Table 1.3 (freshness, granularity, history, interaction)             | Seconds for the floor, hours for planning: why A and B  | 30 s  |
| 5   | Data sources                           | Azure PdM (100 machines, 876,100 hourly rows) + plant simulator      | Real signals, simulated plant; why both                 | 30 s  |
| 6   | Each failure has a signature           | Figure 2.1 (pre-failure z-scores: comp1 volt +1.29, comp2 rotate -1.47, comp3 pressure +2.11, comp4 vibration +1.80) | Basis for BR3 and the vibration demo | 30 s |
| 7   | Five topics, one contract              | Table 2.4 (keys, rates, record sizes, ~3.5 M records / 0.55 GB a day) and Table 2.5 (characteristics -> design) | Event time, order per machine, counters, seq_no | 40 s |

## 3. BR1 and BR2 Demo (about 2.5 minutes)

Scenario `simulator/scenarios/production.yaml`, 10 minutes, the same on every run:

| Time   | Event                                    | What the Production page shows                                      |
| ------ | ---------------------------------------- | ------------------------------------------------------------------- |
| 0-60 s | Normal running                           | OEE around 95 % on all three lines                                  |
| 60 s   | `L1-FILLER` stops for 45 s               | `MACHINE_STOP` for L1-FILLER within seconds; L1 availability drops to 0.25 for that minute |
| 105 s  | It runs again                            | `MACHINE_RESUME`, "after 45 s"                                      |
| 150 s  | Line L2 jams for 20 s, all machines RUN  | `LINE_STALL` for L2 at 160 s (no bottle for 11 s); L2 performance drops to about 0.64, availability stays 1 |
| 240 s  | L3 runs at 70 % speed for 2 minutes      | L3 performance about 0.67, no alert                                 |
| 420 s  | `L2-CAPPER` stops for 30 s               | Second `MACHINE_STOP`, on another line; L2 availability 0.5        |

Measured values for these minutes, to quote on screen: L1 08:01 availability 0.25; L2 08:02 performance 0.635;
L3 08:04 and 08:05 performance 0.667 and 0.665; L2 08:07 availability 0.5 (run of 2026-11-02, fast mode).

Commands (three terminals; the stack needs about 5 GB of Docker memory):

```bash
make up
make job JOB=br1_oee RUN_MODE=stream
make job JOB=br2_stop_alerts RUN_MODE=stream TRIGGER_SECONDS=1
make sim SCENARIO=production
```

Start the two jobs first, wait for "Streaming query started", then start the simulator in real time. Until the
Production page is merged (#22, #23, #27), show the tables instead:

```bash
make check TABLE=oee_by_line
make check TABLE=alerts
```

Points to say during the demo:

- An alert's latency is `write_ts - ts` (event time to Cassandra); target under 5 seconds.
- The jam is caught although no machine reports STOP: that is the line rule of BR2.
- A stop costs availability, a jam or slow running costs performance: the OEE breakdown tells the manager what to do.
- Correctness (one sentence, details in the evaluation part): after killing and restarting the jobs, 7,200 of 7,200
  records and every OEE minute and alert matched an offline recomputation.

## 4. Recording Checklist

- [ ] Docker Desktop with 5 GB (`C:\Users\<you>\.wslconfig`, `memory=5GB`), stack started before recording.
- [ ] `make seed` done, so the simulator replays the PdM signals ("signals: seed profile ... (12 machines)").
- [ ] Clean run: `make down`, then `make up`; old alerts of the same day do not matter (they have other times).
- [ ] Slides 1-7 open in presentation mode; demo terminals arranged next to the page.
- [ ] Export the clip of your part for @thien-nhat (#28).
