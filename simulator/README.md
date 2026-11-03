# simulator

Publishes plant data to Kafka. A Java Maven module (`simulator/`, jar `simulator/target/plant-stream-simulator.jar`):
one clock drives the plant and every topic generator, one tick per simulated second.

| Part | Owner | Issue |
|---|---|---|
| Core simulator, `sensor-readings`, YAML demo scenarios, plugin interface | Trịnh Hoàng Anh | #3 |
| Seed processing (Azure PdM to `seed.parquet`) | Trịnh Hoàng Anh | #2 |
| `qc-results` and `mes-batches` generators | @banhca02 | #15 |
| `erp-inventory` and `production-plan` generators | @thien-nhat | #24 |

## 1. Run

```bash
make sim SCENARIO=production                          # real time, simulator/scenarios/production.yaml
make sim SCENARIO=normal SIM_ARGS="--seconds 300"     # override the run length
make sim SCENARIO=normal SIM_ARGS="--lines 12"        # 48 machines for the throughput test (30 lines = 120)
```

| Option | Meaning |
|---|---|
| `--scenario <file>` | Scenario YAML; without it: 3 lines, random stops, until Ctrl+C |
| `--seconds N`, `--lines N`, `--seed N` | Override the scenario |
| `--generators a,b` | Generators to run (default: every registered one) |
| `--fast` | Do not wait for the wall clock; event time starts at `--start` or where the last run stopped |
| `--out-dir DIR [--limit N]` | Write `DIR/<topic>.jsonl` and `DIR/manifest.json` instead of Kafka, at most N records per topic |
| `--state PATH\|none` | `seq_no` and counter state; default `data/simulator/state.json` (`none` with `--out-dir`) |
| `--manifest PATH` | Default `data/simulator/manifest-<start>.json`, or `DIR/manifest.json` |

Real-time runs wait for each second, so `ts` is the send time and `write_ts - ts` is the end-to-end latency.
`make sample` and `tools/SampleProducer` stay until the demo targets move to the simulator (#1).

## 2. Plant Model

- 3 lines x 4 machines (`L{n}-{MIXER,FILLER,CAPPER,LABELER}`), one sensor record per machine per second.
- Rated speed 10 bottles/s per line (36,000 bottles/hour, slide 3 of the presentation); actual speed 95 % of it.
- A line is a series without buffers: bottles flow only while all 4 machines run, and then the 4 cumulative
  `bottle_count` counters advance together. When one machine stops, the others still report `RUN` (blocked or
  starved) with their counters standing still.
- Random stops: exponential time between failures (`mtbf_seconds`) and to repair (`mttr_seconds`, at least 5 s).
- Signals (RUN mean / STOP mean, standard deviation): vibration 0.45 / 0.05 (0.03), temp 55 / 35 (1.5),
  pressure 3.2 / 0 (0.1), current 12 / 0.5 (0.6), the same as `SampleProducer`. The seed (#2) will replace the
  constant means with the Azure PdM profile.
- Counters and `seq_no` are saved after every second, so a restart continues them instead of starting from 0.

## 3. Scenarios

`simulator/scenarios/<name>.yaml`, snake_case keys; an unknown key or machine fails before anything is sent.

| Scenario | Story |
|---|---|
| `normal` | Random stops only, until Ctrl+C |
| `production` | BR1, BR2: L1-FILLER stop, L2 silent jam, L3 at 70 % speed, L2-CAPPER stop (10 min, deterministic) |
| `maintenance` | BR3, BR4: 2 min baseline, then L3-MIXER degrades like `--degrade L3-MIXER` |
| `demo` | All 8 BRs: stop, jam, degradation, low filler pressure with more defects, receipts cut (15 min) |

Events (`at` and `duration` in seconds, `duration: 0` = until the end):

```yaml
events:
  - {at: 60, duration: 45, type: stop, machine: L1-FILLER}              # machine in STOP
  - {at: 150, duration: 20, type: jam, line: L2}                       # all RUN, no bottle moves
  - {at: 240, duration: 120, type: slow, line: L3, factor: 0.7}         # 70 % speed
  - {at: 300, type: degrade, machine: L3-MIXER, rate: 0.002}            # vibration, temp, current drift
  - {at: 420, duration: 180, type: shift, machine: L2-FILLER, signal: pressure, delta: -0.8}
  - {at: 420, duration: 180, type: param, key: qc.defect_multiplier, value: 5}   # read by a generator
```

## 4. Write a Generator (plugin)

1. Add a class in `simulator/src/main/java/vn/edu/hcmut/plantstream/simulator/generators/` that implements
   `Generator`, with a constructor taking its own seeded `java.util.Random`:

   ```java
   public final class QualityGenerator implements Generator {
     private final Random random;

     public QualityGenerator(Random random) {
       this.random = random;
     }

     @Override
     public void tick(Tick tick, Emitter out) {
       for (Line line : tick.lines()) {
         double pressure = line.machine("FILLER").pressure();
         double multiplier = tick.param("qc.defect_multiplier", 1.0);
         for (long i = 0; i < line.bottlesThisTick(); i++) {
           Map<String, Object> fields = new LinkedHashMap<>();
           fields.put("line", line.id());
           // ... bottle_id, batch_id, result, score
           out.emit("qc-results", line.id(), fields);
         }
       }
     }
   }
   ```

2. Register it in `generators/Generators.java` (one line, the commented entries are reserved).
3. Add a unit test that runs `Simulator` with `--out-dir`-style `JsonlSink` and checks your records (see
   `SimulatorTest`).

What the core gives a generator (`Tick`): the event time `ts()`, the tick `number()`, every line
(`flowing()`, `bottlesThisTick()`, `bottleCount()`, `machine(type)`) and machine (`state()`, `bottleCount()`,
`vibration()`, `temp()`, `pressure()`, `current()`), and `param(key, default)` from the scenario.

What the core does for you: it writes `ts` (the tick's event time, `yyyy-MM-dd'T'HH:mm:ss.SSS+07:00`) and
`seq_no` (1, 2, 3, ... per topic and key, continued across restarts) into every record; a generator must not set
them. Other timestamps (`start_ts`, `end_ts`) can be passed as `OffsetDateTime`, dates as `LocalDate`.

Porting from the Python branches (#15, #24): drop the generator's own clock and `seq_no` counters, take the QC
volume from `line.bottlesThisTick()` (so QC counts match the sensor counters) and the consumption from the line
counters, and read the demo knobs from `tick.param(...)` instead of a scenario name.

## 5. Conventions

- Kafka keys: `sensor-readings` by `machine_id`, `qc-results` by `line`, `mes-batches` by `batch_id`,
  `erp-inventory` by `material`, `production-plan` by `line` (`contracts/README.md`).
- The producer is idempotent (`enable.idempotence=true`, `acks=all`): a retried send is never stored twice.
- Every run writes a manifest: record count and first/last `seq_no` per topic and key, git SHA, parameters and the
  SHA-256 of the files. The correctness check (#7) compares it with what reached Parquet and Cassandra.
