# simulator

Publishes plant data to Kafka. Java, as a Maven module added to the root `pom.xml`; replaces the sample producer
in `tools/`.

| Part | Owner | Issue |
|---|---|---|
| Core simulator, `sensor-readings`, YAML demo scenarios, plugin interface | Trịnh Hoàng Anh | #3 |
| Seed processing (Azure PdM to `seed.parquet`) | Trịnh Hoàng Anh | #2 |
| `qc-results` and `mes-batches` generators | @banhca02 | #15 |
| `erp-inventory` and `production-plan` generators | @thien-nhat | #24 |

Conventions:
- 3 lines x 4 machines (`L{1..3}-{MIXER,FILLER,CAPPER,LABELER}`), one sensor record per machine per second.
- Rated speed 10 bottles/s per line (36,000 bottles/hour, slide 3 of the presentation).
- Generators are plugins of the core simulator so one process drives every topic from the same clock.
