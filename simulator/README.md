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
