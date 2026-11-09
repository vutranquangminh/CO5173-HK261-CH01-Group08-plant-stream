# simulator

Publishes plant data to Kafka. A Java Maven module (`simulator/`, jar `simulator/target/plant-stream-simulator.jar`):
one clock drives the plant and every topic generator, one tick per simulated second.

| Part | Owner | Issue |
|---|---|---|
| Core simulator, `sensor-readings`, YAML demo scenarios, plugin interface | Trịnh Hoàng Anh | #3 |
| Seed processing (Azure PdM to `seed.parquet`) | Trịnh Hoàng Anh | #2 |
| `qc-results` and `mes-batches` generators | @banhca02 | #15 (Java `QualityGenerator`) |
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
| `--profile DIR\|none` | Seed profile of the running signals; default `data/seed/profile` when it exists (`make seed`) |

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
  pressure 3.2 / 0 (0.1), current 12 / 0.5 (0.6), the same as `SampleProducer`.
- With the seed (`make seed`, section 7) a running machine replays its Azure PdM profile instead: the value of
  that second of the plant day, noise included, then the scenario drift and shifts on top. Stopped machines and
  the samples (`make samples`) keep the constant means.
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

## 4. Quality and MES generator (#15)

`generators/QualityGenerator.java` is registered alongside `sensor` in `Generators.java`.
Each simulated second it inspects exactly the bottles that left each line (`bottlesThisTick`),
so a stopped line emits no QC inspections. The same one-minute batch ID appears in the
MES open/close records and every QC inspection. On minute boundaries the simulator flushes
previous sensor/QC records before the MES close. The `demo` scenario multiplies the L2
defect probability using `qc.defect_multiplier`; a separate `rising-defects` scenario name
forces a visible L1 spike. To inspect records without Kafka:

```bash
docker compose -f docker-compose.dev.yml run --rm simulator --scenario simulator/scenarios/demo.yaml --seconds 125 --fast --state none --profile none --out-dir data/qc-demo
```

The older `simulator/quality.py` and `quality_fixture.py` remain as historical
PySpark-era reference code; `make sim` runs the Java generator, not those files.

## 5. Write a Generator (plugin)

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

## 5. Quality streams (issue #15)

The `qc-results` and `mes-batches` streams represent synthetic per-bottle inspections
and minute-long production batches. QC records are keyed by line, and each QC
record references its MES `batch_id`; MES records are keyed by `batch_id`. A
batch gets an opening event at the start of its minute and a closing update at
the next minute boundary. Timestamps carry a UTC offset.

### Standalone Python fixture (issue #15)

The Python implementation exposes `quality.QualityGenerator.tick(now, scenario)`:
it accepts a timezone-aware event clock and returns `(topic, key, value)`
events without owning a Kafka client. Its default fixture simulates nominally
10 bottles/s per line, with approximately 1% faulty bottles during normal
operation. The `rising-defects` fixture raises the fault rate for L1 to 30%
starting in the second simulated minute. These synthetic QC/MES values are
not derived from Azure PdM data.

The fixture can print JSONL envelopes (with `topic`, `key`, and `value`), save
them to a file, or publish acknowledged records to Kafka:

```bash
python -m unittest simulator.test_quality -v
python -m simulator.quality_fixture --scenario rising-defects --output quality.jsonl
python -m simulator.quality_fixture --scenario rising-defects --bootstrap 127.0.0.1:9092
python -m simulator.quality_fixture --scenario rising-defects --bootstrap 127.0.0.1:9092 --realtime
```

Start Kafka and create the topics with `make up` before publishing. The fixture
defaults to 120 seconds of simulated time, emitting as fast as Kafka accepts
records. Use `--realtime` to pace it at one tick per second. Reusing the same
`--anchor` reproduces its IDs and sequence numbers; use a different anchor for
a distinct run.

### Integration with the Java simulator

The shared simulator documented above is implemented in Java, so the Python
fixture does **not** automatically become a Java `Generator`. To integrate
QC/MES into `make sim`, port the logic to a Java implementation of `Generator`
and register it in `generators/Generators.java` as described in section 4.
Use `tick.lines()`, `line.bottlesThisTick()`, and `tick.param(...)` instead of
a separate clock, fixed bottle throughput, or a hard-coded scenario name.
Let the Java core set `ts` and `seq_no` (monotonically per topic **and key**,
with persisted state). This ensures QC counts track production speed/stops
and its batches share the core's event time. The `demo` scenario's
`qc.defect_multiplier` is a separate knob from the Python fixture's
`rising-defects` scenario; do not assume they yield the same defect rate.

BR5 processing belongs to issue #16, not to the stream generator in issue #15.

## 6. Conventions

- Kafka keys: `sensor-readings` by `machine_id`, `qc-results` by `line`, `mes-batches` by `batch_id`,
  `erp-inventory` by `material`, `production-plan` by `line` (`contracts/README.md`).
- The producer is idempotent (`enable.idempotence=true`, `acks=all`): a retried send is never stored twice.
- Every run writes a manifest: record count and first/last `seq_no` per topic and key, git SHA, parameters and the
  SHA-256 of the files. The correctness check (#7) compares it with what reached Parquet and Cassandra.

## 7. Seed (Azure Predictive Maintenance)

Source: [Microsoft Azure Predictive Maintenance](https://www.kaggle.com/datasets/arnabbiswas1/microsoft-azure-predictive-maintenance)
on Kaggle (sign-in needed; the original Azure blob links no longer resolve). Unzip the five `PdM_*.csv` files into
`data/seed/azure-pdm/` (git-ignored), then:

```bash
make seed      # Spark job seed_prepare, about a minute
```

| Output (`data/seed/`) | Used by |
|---|---|
| `seed.parquet` | BR3 baseline: `SEED_PATH=data/seed/seed.parquet` (`machine_id, line, second, state, vibration, temp, pressure, current, pdm_machine, pdm_day`) |
| `profile/part-*.csv.gz` | The simulator (same values as `seed.parquet`) |
| `maintenance.csv` | BR4 history: `MAINT_PATH=data/seed/maintenance.csv` (`machine_id, maint_ts, component, note`) |
| `summary.json` | Report section 2: data characteristics, failures, the 24 hours before each kind of failure |

How the seed is built:

1. The 12 PdM machines with the most failures become `L1-MIXER` .. `L3-LABELER` (ties: lower PdM id).
2. Each gets a normal day: the first full day with no failure within 7 days on either side.
3. PdM signals are z-scored over the year of their machine and mapped to plant signals: vibration -> vibration,
   pressure -> pressure, volt -> current, rotate -> temp (PdM has no temperature; rotation stands in for load).
4. Hourly values are interpolated to seconds: `mean + 0.5 x sd x z(t) + sd x noise`, with the plant means and
   standard deviations above. The PdM shape (0.5 sd, `SEED_SHAPE`) stays smaller than the second-to-second noise,
   so a healthy minute stays close to its baseline and a scenario degradation stands out. The noise is a hash of
   machine and second, so every run writes the same values.
5. Maintenance dates move so the last PdM day becomes the day the job runs (`SEED_ANCHOR=yyyy-MM-dd` to fix it);
   BR4's days since the last maintenance then make sense.

Lines beyond the seed (`--lines 12`, `--lines 30`) reuse the machine of the same type on lines 1-3, one hour later
per round.

## Supply plugin (#24)

`SupplyGenerator` is registered as `supply`: `--generators sensor,supply`. It uses
the shared clock/sequence emitter, produces inventory snapshots every five minutes
and seven days of shift plans, subtracts actual LABELER output, and checkpoints
stock and receipt state alongside core simulator state. `erp.receipt_cut` disables
receipts; `supply.shift_target` overrides planned bottles per eight-hour shift.
Product is `WATER_500ML`, with the committed BOM of one BOTTLE/CAP/LABEL per bottle.

`SupplyFixture` is a separate Java producer for controlled complete-day history;
`tools/demo_supply.py` runs it for the supply web demo. It preserves the previous
fixture event shapes and date-based identities. It is not a live core replacement.
