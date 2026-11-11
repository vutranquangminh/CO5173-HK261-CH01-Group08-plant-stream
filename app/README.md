# Web app and supply demo

The web app uses Angular and a read-only Spring Boot API on Java 17. Its Cassandra
queries follow the current schema on `main`. Each BR owner supplies upstream data;
BR7 and BR8 are the supply scope maintained here.

## Run the Java BR7/BR8 demo

With Docker Desktop running, from the repository root:

```sh
python tools/demo_supply.py
```

Python is only the host command wrapper and uses its standard library. The
simulator, fixture producer and both Spark jobs run in Java 17 containers; no
Python packages or PySpark are required. The command builds the Maven modules,
starts Kafka/Cassandra, initializes topics/tables, publishes controlled history,
runs BR7/BR8 in both `plant` and `plant_b`, and starts Spring and Angular.

Open **http://127.0.0.1:8088/supply**, select the day printed by the command and
use Spring API as the source. Backend health: http://127.0.0.1:8081/actuator/health.
The direct backend host port can be selected with `BACKEND_PORT` (default 8081).
For example, in PowerShell set `$env:BACKEND_PORT='18081'` before starting the
demo if the default host port is unavailable. Nginx continues to reach the
backend internally on port 8080; the web URL stays on 8088.
For a fixed repeatable date:

```sh
python tools/demo_supply.py --anchor 2026-11-08T00:00:00+07:00
python tools/smoke_supply.py --day 2026-11-08
```

Expected per material: stock 10,000, next-eight-hour demand 12,000, shortage 2,000;
MA7 and each of the next three daily forecasts are 1,100, reorder date is five
days after the anchor. The fixture is finite synthetic history with complete
midnight boundaries, rather than a continuously running live simulator.
Same-date replay reuses identical records; another date uses newer identities.
Do not mix live simulator and fixture producer identities in the same scenario.

The command verifies supply data. The other pages retain their APIs and can show
results of the jobs owned by other members; starting those jobs and validating
BR1-BR6 are separate from this supply demo.

## Build and checks

For live request matrices, invalid-input cases and concurrent HTTP load, see
[`tools/api_checks/README.md`](../tools/api_checks/README.md).

```sh
docker compose -f docker-compose.dev.yml run --rm --no-deps maven verify
python tools/check_supply_java.py
python tools/check_supply_stream.py --day 2026-11-08
```

The first command builds Spark, simulator, tools and the web backend and runs
unit tests, including the preserved Python-to-Java BR7/BR8 behavior cases.
The second requires the stack and built jars; it exercises real Spark and
Cassandra in a disposable keyspace, including sink failure/retry, corrected
history and known-to-null-to-known forecast updates. It drops only that test
keyspace. The third runs both continuous Java queries against the populated demo,
replays its fixture, checks fresh sink writes, then stops its test runners.
Frontend checks are `npm ci`, `npm run lint`, `npm run test:ci` and
`npm run build` in `app/frontend` (Node 22.12+).

The read-only backend has a further Cassandra integration profile:
`mvn -f app/backend/pom.xml -Pintegration verify` with a working Docker socket.
The root build includes its unit tests; the profile also checks combined coverage.

## Live simulator and hourly forecast

```sh
docker compose -f docker-compose.dev.yml run --rm simulator --generators sensor,supply
python tools/supply_schedule.py --once
python tools/supply_schedule.py
```

The registered supply plugin emits stock snapshots and seven days of shift plans,
uses LABELER output for consumption, honors `erp.receipt_cut`, and checkpoints
inventory with the simulator's counters and sequence numbers. BR8 needs seven
complete observed days before it reports a known MA7. The hourly scheduler runs
one batch pass per keyspace without overlapping passes.

Java supply offsets and journal live under
`checkpoints/<keyspace>/<job>/java-v1/`; previous Python checkpoints are retained
and are not reused. The initial Java run replays available Kafka records. Retained
Kafka history must cover the desired correction window. The SQLite journal is a
bounded single-host coordinator (2.5 million events); Spark computes per line on
executors. Multi-host use requires shared paths and a distributed state design.
Ambiguous stock boundaries and incomplete days remain unknown. Only bracketed
same-product daily boundaries of at most two seconds can be interpolated; unseen
counter resets cannot be inferred.
