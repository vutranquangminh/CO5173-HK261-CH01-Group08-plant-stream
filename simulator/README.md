# simulator

Publishes plant data to Kafka. Replaces `tools/produce_sample.py`.

| Part | Owner | Issue |
|---|---|---|
| Core simulator, `sensor-readings`, YAML demo scenarios, plugin interface | TV1 | #3 |
| Seed processing (Azure PdM to `seed.parquet`) | TV1 | #2 |
| `qc-results` and `mes-batches` generators | TV3 | #15 |
| `erp-inventory` and `production-plan` generators | TV4 | #24 |

Conventions:
- 3 lines x 4 machines (`L{1..3}-{MIXER,FILLER,CAPPER,LABELER}`), one sensor record per machine per second.
- Rated speed 10 bottles/s per line (36,000 bottles/hour, slide 3 of the presentation).
- Generators are plugins of the core simulator so one process drives every topic from the same clock.

## ERP / production-plan plugins

`supply.inventory_event(...)` and `supply.plan_event(...)` take the caller's
offset-aware event clock and positive sequence number. They return `(topic, key,
value)` without owning a thread, clock or Kafka client. The core plugin interface
has not landed yet; these functions are the integration seam for its owner.
Fields match `spark/common/schemas.py`; no topic schema was extended.

ERP values are **absolute stock snapshots**, already including `qty_received`
and consumption through `ts`. Receipt quantity is informational. Material key =
`material`; plan key = `line`. A plan replaces `(shift_date, shift, line)`; zero
target cancels it. Latest event time wins, with `seq_no` breaking ties. Demo shifts
are A 00:00–08:00, B 08:00–16:00, C 16:00–24:00 Asia/Ho_Chi_Minh.
`bom.json` defines explicit material units and quantities per bottle for the demo
product; unknown products must fail validation downstream.

Run from repository root:

```sh
python -m unittest simulator.test_supply -v
python -m simulator.supply_fixture --scenario shortage --output supply.jsonl
pip install kafka-python==2.3.3
python -m simulator.supply_fixture --scenario shortage --bootstrap 127.0.0.1:9092
```

The finite adapter publishes 25 acknowledged events: seven complete synthetic
days of representative `L1-LABELER` counters (MA7 = 1100 bottles/day), three
10,000-piece stock snapshots, seven historical product plans and one
12,000-bottle shift plan. CAP shortage is
2,000 pieces before production starts. `receipt` adds a 5,000-piece receipt
included in a new 15,000 snapshot; `reset` adds a counter reset; `late` delivers
an older snapshot last; `plan-change` replaces the 12,000 target with 15,000.
No inventory receipt is inferred from sensor history.
These fixtures are generated data, unrelated to Azure PdM.

Replay uses identical timestamps and sequence IDs deliberately. Each topic/key
must have one logical producer; retries/restarts can repeat events and consumers
must deduplicate them. For a new run choose a new midnight `--anchor` and a
`--seq-start` above the previous producer sequence. This finite adapter does not
replace the shared real-time simulator or persist a live producer's sequence.
