# Demo: Maintenance (BR3, BR4)

**Document version:** 1.0

**Last updated:** 2026-10-29

**Audience:** @vutranquangminh recording the Maintenance part of the video; @thien-nhat assembling it (#28)

Recording plan for the maintenance engineer's story: one machine starts to degrade, its health score falls within
minutes, and the hourly repair plan ranks it first with the next shift change as the stop.

## 1. Run the Scenario

```bash
make clean
make demo-maintenance
```

`make demo-maintenance` takes about 8 minutes:

| Step                                    | What happens                                                    | Duration |
| --------------------------------------- | --------------------------------------------------------------- | -------- |
| `make up`                               | Kafka, Cassandra, topics and tables                             | ~1 min   |
| sample, `raw_to_parquet`, `br3_baseline` | 2 minutes of normal data, baseline of 12 machines              | ~3 min   |
| `br3_machine_health` in stream mode     | Health per machine per minute, about 1 s latency                | running  |
| sample with `--degrade L3-MIXER`        | L3-MIXER vibration, temp and current drift upward               | 3 min    |
| `br4_repair_plan` with `SLOPE_FULL=50`  | Ranking of the 12 machines, L3-MIXER first, stop at next shift  | ~1 min   |

`SLOPE_FULL=50` keeps sampling noise of a few minutes of history from flagging normal machines (see
`docs/reference/01-spark-jobs.md`).

## 2. Shots

| #   | Shot                                                         | Show                                                      | Talking point                                                  |
| --- | ------------------------------------------------------------ | --------------------------------------------------------- | -------------------------------------------------------------- |
| 1   | Maintenance page, health table of the 12 machines            | All green, health around 98                               | Baseline from the seed; z-score per sensor                     |
| 2   | Same page while the degrade sample runs                      | L3-MIXER turns amber then red; 24-hour trend falls        | Health = 100 - 10 x the largest z; refreshed every 2 s         |
| 3   | Repair plan table                                            | L3-MIXER rank 1, "repair at next stop", next shift change | Risk from health, trend and days since maintenance             |
| 4   | Terminal: `make check TABLE=machine_health`                  | `last_event_ts` vs `write_ts`                             | End-to-end latency about 1 second (solution A)                 |

Until the web app skeleton (#22) and the Maintenance page land, record shots 2-4 from the terminal with
`make check TABLE=machine_health` and `make check TABLE=repair_plan`.

## 3. Expected Numbers

From the validation runs on 2026-10-29:

| Measure                                   | Value                         |
| ----------------------------------------- | ----------------------------- |
| Health of a normal machine                | 96-99                         |
| Health of the degrading machine, 3 minutes | 96 -> 90 -> 64 -> 52 (41 at the end of the scenario) |
| Latency `write_ts - last_event_ts` (stream) | 0.9-1.0 s                   |
| Repair plan (`SLOPE_FULL=50`)             | degrading machine rank 1 and the only one flagged, risk 0.64-0.69 |
