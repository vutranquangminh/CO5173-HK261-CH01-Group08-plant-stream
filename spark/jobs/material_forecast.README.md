# BR8: material forecast (Java)

Entry point: `MaterialForecast`, registered as `material_forecast`.

```sh
make job JOB=material_forecast RUN_MODE=batch KEYSPACE=plant_b
python tools/supply_schedule.py --once
```

Uses the BR7 Java ingestion/journal and per-line executor calculations, with its
own offsets for each keyspace. Seven complete plant days form MA7; the next three
daily forecast quantities are that mean. Missing coverage remains null and an
observed zero day is zero. Daily intervals include all 86,400 seconds. Only short
bracketed (at most two seconds), same-product, non-reset daily boundaries can be
interpolated; no future sample beyond the calculation clock is used.

Reorder date is today if stock is at or below reserve. Otherwise it is today plus
max(0, floor((stock-reserve)/MA7 - lead_time_days)). Unknown stock/history produces
unknown reorder date; zero use above reserve has no reorder date.

Writes `material_forecast`, explicitly writing nulls to retract obsolete known
values after corrections. The host's standard-library scheduler runs a batch
pass in `plant` and `plant_b` each hour and prevents overlapping scheduler
instances. Run continuously under a service manager when required.

`python tools/check_supply_java.py` verifies real Spark/Cassandra replay,
corrections and known-to-null-to-known behavior in a disposable keyspace.
