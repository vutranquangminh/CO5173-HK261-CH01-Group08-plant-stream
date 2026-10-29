# BR7 material shortages

Merge generator #24 first for `simulator/bom.json`, or supply another BOM with
`SUPPLY_BOM`. Initialize Kafka/Cassandra with the existing `make up`, publish
`python -m simulator.supply_fixture --bootstrap 127.0.0.1:9092`, then run:

```sh
make job JOB=material_shortage RUN_MODE=batch KEYSPACE=plant
make job JOB=material_shortage RUN_MODE=stream KEYSPACE=plant
make job JOB=material_shortage RUN_MODE=batch KEYSPACE=plant_b
PYTHONPATH=spark python -m unittest common.test_supply_model common.test_supply_state -v
```

Use one writer per keyspace. Never run two copies against the same checkpoint.
The Compose Spark service mounts checkpoints into the repo; preserve **both**
the SQLite journal and Spark offsets across restarts. The same code processes A
continuously and B with availableNow. Batch mode is a single run, not a schedule.

Stock snapshots include receipts and production through their timestamp.
Only increments observed after that snapshot are deducted. Use one LABELER
counter per line; other machine counters are ignored. A lower counter starts an
observed reset epoch and contributes its current value. An unobserved reset
between samples cannot be recovered from this schema. Conflicting event IDs
fail, identical IDs are ignored, and older snapshots cannot replace newer ones.

Plans replace `(shift_date, shift, line)`. A/B/C start at 00/08/16 local time;
eight-hour demand sums the overlapping planned rates for known plans/lines.
Absence of a plan means no scheduled production; publish zero targets to cancel
earlier plans. There is no additional safety stock in shortage calculations.
`reorder_point` is carried for BR8. `hours_left = stock / (planned_8h_demand / 8)`
is planned coverage, with null when no rate is available.

When counters straddle a snapshot boundary, telemetry does not cover an active
planned interval, or product attribution is ambiguous, stock stays null and no
shortage claim is emitted. A day with one planned product uses that product;
mixed-product days need counter intervals contained in a known shift. No default
product is invented. Unknown BOM products fail configuration/processing.

Alerts use deterministic `(material, local day, as_of, MATERIAL_SHORTAGE)` keys.
`value` is shortage quantity in the BOM unit, `threshold=0`. A zero quantity is
an informational available status at that event time. Historical alerts remain
historical; clients must not interpret every stored alert as currently active.

This implementation targets the **single-host local demo**: foreachBatch uses
a SQLite driver journal, not a distributed Spark state store. Eight days of
event-time corrections are supported; older arrivals fail visibly. State is
capped at 2.5M events and input at 100k events/microbatch (`SUPPLY_MAX_BATCH`).
The journal is reread for calculation, so sustained production loads require
distributed/incremental state and measured memory/lag before capacity claims.
The separate Kafka load harness does not establish this job's capacity.
Writes to inventory and alerts are separate idempotent upserts, not an atomic
cross-table transaction. Replaying a failed batch repairs partial writes.
