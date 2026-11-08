# BR7: material shortage (Java)

Entry point: `MaterialShortage`, registered as `material_shortage`.

```sh
make job JOB=material_shortage RUN_MODE=stream KEYSPACE=plant
make job JOB=material_shortage RUN_MODE=batch KEYSPACE=plant_b
```

The same Spark Java code uses a processing-time trigger for A and available-now
for B. It reads `erp-inventory`, `production-plan` and LABELER `sensor-readings`.
`simulator/bom.json` maps product output to material consumption (`SUPPLY_BOM`
overrides the path). Stock is an absolute snapshot including receipts; the job
subtracts only subsequent observed consumption and never adds receipts twice.
Shift demand covers the next eight hours, with the newest published version per
(line, day, shift), including zero/cancellation. Unknown coverage remains null.

Writes `inventory_now` and shared `alerts` (`br=BR7`). A SQLite journal beside
independent Java Spark offsets validates keys/identities and commits each input
batch before sinks. Retrying a sink write recomputes deterministic upserts.
Snapshots and bounded eight-day history survive restart; line calculations run on
Spark executors. `SUPPLY_MAX_EVENTS` defaults to 2,500,000 and `SUPPLY_MAX_BATCH`
to 100,000. State is single-host; executors must see the shared exported path.

See `app/README.md` for the reproducible Java producer-to-web demo and real sink
regression. Java migration parity cases live in `spark/src/test/resources/`.
