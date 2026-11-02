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

## Quality streams (issue #15)

`quality.QualityGenerator.tick(now, scenario)` takes the shared, timezone-aware
event clock and returns `(topic, key, value)` events. It does not own a Kafka
client. Every tick publishes one inspection per bottle (10 bottles/s for each
line), keyed by line to `qc-results`; one open MES event per line starts each
minute-long batch, followed by a closing update at the next minute boundary.
MES is keyed by batch ID, and QC references the same ID. Every topic has its own
increasing `seq_no`; timestamps include the UTC offset. The rising-defects
scenario starts at the second minute and sets L1 to 30% faulty bottles; normal
operation has about 1% faults. All values are synthetic, not Azure PdM data.

Until the shared simulator core is merged, a finite test adapter can print
JSONL envelopes (with `topic`, `key`, `value`), save them to a file, or publish
acknowledged records to Kafka:

```bash
python -m unittest simulator.test_quality -v
python -m simulator.quality_fixture --scenario rising-defects --output quality.jsonl
python -m simulator.quality_fixture --scenario rising-defects --bootstrap 127.0.0.1:9092
python -m simulator.quality_fixture --scenario rising-defects --bootstrap 127.0.0.1:9092 --realtime
```

Start Kafka and create topics with `make up` before publishing. The adapter
defaults to 120 seconds of event time and sends the events as fast as Kafka can
accept them; `--realtime` sends one tick per second. The plugin can also be
called by the shared simulator. Replaying the same anchor produces identical IDs and sequence
numbers; choose a new `--anchor` for a distinct run. BR5 processing lives in
issue #16 and is not part of this branch.
