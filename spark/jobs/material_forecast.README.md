# BR8 material forecast and hourly runner

Depends on #25's common calculations/journal and #24's BOM. Merge #24, then
#25, then #26. The #26 branch currently includes the #25 commit so it can be
tested independently before that dependency is merged.

```sh
make job JOB=material_forecast RUN_MODE=batch KEYSPACE=plant
make job JOB=material_forecast RUN_MODE=batch KEYSPACE=plant_b
PYTHONPATH=spark python -m unittest common.test_material_forecast tools.test_supply_schedule -v
python tools/supply_schedule.py --once
python tools/supply_schedule.py --interval-seconds 3600 --keyspaces plant plant_b
```

Initialize infrastructure and publish the generator fixtures first. The runner
is a foreground hourly scheduler, separate from Spark's availableNow trigger.
It runs keyspaces sequentially without overlapping its own passes, preserves
offsets and reports failures. `--once` exits nonzero if either keyspace fails.
Repeated mode retries on the next pass. Run one scheduler instance per repo;
do not run another manual forecast job against its checkpoints. A service
manager must supervise/restart it if an always-on schedule is needed. After an
unclean crash, verify no runner remains before removing only the scheduler
lock file. Keep journal and offset data.

Each material uses the previous seven **complete local days**, excluding today,
from representative LABELER counter deltas and the day's planned product/BOM.
All known planned lines need boundary samples at 00:00:00 and 23:59:59. Missing
days/lines are unknown, not zero; a complete observed zero-production day is a
valid zero. Counter samples cannot prove that an unobserved reset never occurred.
Synthetic boundary fixtures are controlled history, not production-quality
evidence of sensor completeness. Late historical plan corrections are applied
using the latest version known at calculation time.

For [1000,1100,1200,1000,1300,1100,1000], MA7 = 1100 pieces/day. Forecasts for
tomorrow and the following two days each equal that mean. Missing history
writes three rows with null forecast/reorder fields to replace stale values.
Unknown stock also gives an unknown reorder date. With positive consumption:

`order_days = max(0, floor((stock - reorder_point) / MA7 - lead_time_days))`

Order today if stock is at/below the reserve; with zero consumption and stock
above reserve there is no projected reorder date. This is an explicit reserve
and lead-time policy, not machine learning. The demo 10000/2000/1100/2 case
orders five days after the calculation date.

The forecast job owns only `material_forecast`; it does not overwrite BR7
inventory/alerts. Its input journal/checkpoint is separate from BR7 and from the
other keyspace. A/B use identical formulas and fixtures; their trigger cadence
must be coordinated with the group's overall comparison. The single-host,
eight-day correction/driver-state limits from BR7 also apply. No throughput
claim for this job follows from the separate Kafka-only load test.
