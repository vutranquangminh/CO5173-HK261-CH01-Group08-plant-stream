# app

## Angular + Spring local supply demo

From repository root with Docker Desktop running:

```sh
python tools/demo_supply.py
```

This initializes the existing Kafka/Cassandra services, publishes controlled
synthetic history and plans, runs BR7/BR8 for both `plant` and `plant_b`, and
builds/starts the app. Open **http://127.0.0.1:8088/supply** (Spring API source,
current plant day). Backend health: http://127.0.0.1:8081/actuator/health.
First run downloads images/dependencies. Existing data/checkpoints are retained.
Only one instance of these repo services should run on the host.

Assert the known fixture through Nginx and the real Spring API:

```sh
python tools/smoke_supply.py --day 2026-10-30
```

Use the date selected by the demo command. This checks SPA route delivery and
BR7/BR8 data/provenance/validation for A/B; browser canvas/responsive inspection
and the other six BRs remain separate acceptance checks.

The finite fixture uses the selected midnight as its clock; it is not a live
real-time simulator. For a repeatable date use
`python tools/demo_supply.py --anchor 2026-10-30T00:00:00+07:00` and select that
date in the app. The command assigns a stable sequence range per anchor date;
same-date replay does not duplicate consumption, and another date revises the
overlapping synthetic history with newer counter-point versions.
Do not mix different scenarios with reused sequence identities on a live topic.

To build/start just the app against initialized Cassandra:

```sh
docker compose -f docker-compose.dev.yml -f docker-compose.app.yml --profile app up -d --build --wait backend frontend
```

Nginx serves SPA routes and forwards `/api/` to Spring inside the Compose network.
Ports 8088/8081 leave Angular dev port 4200 and standalone Spring port 8080 free.
Health checks establish app/process availability, not all-BR data readiness.
Default source is Spring API; demo fixtures remain an explicitly selected option.

Only BR7/BR8 have generator-to-Cassandra jobs in this integration branch. The
other six dashboards expose their existing APIs but require the other owners'
jobs; empty data must not be represented as completed all-eight-BR integration.

Angular pages call the read-only Spring backend. Each BR owner supplies its
upstream Cassandra results.

| Page | User group | BRs | Owner |
|---|---|---|---|
| Production | Production manager | BR1, BR2 | TV1 |
| Maintenance | Maintenance engineer | BR3, BR4 | TV2 |
| QA | QA staff | BR5, BR6 | TV3 |
| Supply | Supply planner | BR7, BR8 | TV4 |

Conventions:
- Read Cassandra only (keyspace `plant` for solution A, `plant_b` for B); never write.
- Compute `day` in `Asia/Ho_Chi_Minh`, the same time zone as Spark.
- Alerts refresh every 2 seconds while visible; metrics refresh on filter changes or explicit refresh.
- Page load under 2 seconds is a target to measure, not an established performance result.
