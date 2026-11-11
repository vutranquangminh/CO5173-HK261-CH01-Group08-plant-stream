# Run live HTTP checks

These standard-library Python scripts extend the existing local `smoke_api.py`
and the backend's Cassandra sample cases. They send real requests, validate
response values and provenance, and save JSON plus readable Markdown reports.
Exit code is nonzero when a request/assertion fails. Load requests are not retried.

## Real Java supply demo

From the repository root, with Docker Desktop running:

```sh
python tools/demo_supply.py --anchor 2026-11-08T00:00:00+07:00
python tools/check_web_api.py --scenario supply-demo --day 2026-11-08 --output data/api-checks/real/functional.json
python tools/load_web_api.py --scenario supply-demo --day 2026-11-08 --requests 200 --concurrency 1 5 10 20 --output data/api-checks/real/load.json
```

The default base is `http://127.0.0.1:8088`, the same Nginx -> Spring path used by
the app. Checks include four SPA routes and their static assets, all 11 business
API paths for A/B, actual BR7/BR8 fixture values, missing data, invalid parameters,
unsupported HTTP methods and response media types. BR1-BR6 may have empty results
on the supply demo. No metric is invented to make those routes pass.

`--backend-base URL` optionally checks the direct backend's health and disabled
OpenAPI route; its host port must be reachable. `--outage-base URL` optionally
checks an instance explicitly configured with an unavailable database. Neither
option is needed to test the normal Nginx app path.

## All eleven APIs with known A/B sample rows

```sh
python tools/run_web_checks.py --requests 200 --concurrency 1 5 10 20
```

This creates a **separate** Cassandra/Spring/Nginx stack on ports 18081/18088,
loads `fixtures.cql`, and adds an outage-only backend on 18082. It uses the repo's
actual CQL schema. A and B contain deliberately different OEE, health, stock,
forecast and trace-lot values, so cross-solution contamination is a failure.
Nulls, ordering, `hasMore`, half-open time ranges and repair-plan versions are
also checked. The outage endpoint must return 503, without mock fallback or
internal connection details.

These are **synthetic stored results for web API testing**. They do not represent
BR1-BR6 Kafka/Spark calculations. The real demo's containers/data are not touched.
Afterward, the test containers and their disposable volumes are removed; reports
remain in `data/api-checks/fixture/`. Use `--keep-running` to inspect the fixture
on port 18088. Override ports with `--port`, `--backend-port`, `--outage-port`.

### Reuse already built images

If the Docker registry is unavailable, use images already built from the source
being tested. The runner requires explicit image names with `--no-build`:

```sh
python tools/run_web_checks.py --no-build --backend-image YOUR_BACKEND_IMAGE --frontend-image YOUR_FRONTEND_IMAGE
```

For a backend source change, first build/test the Maven jar. A locally built
Java 17 backend image can provide the runtime without downloading another JRE:

```sh
docker compose -f docker-compose.dev.yml run --rm --no-deps maven -f app/backend/pom.xml package
docker build --pull=false --network none -f tools/api_checks/Dockerfile.prebuilt --build-arg BACKEND_RUNTIME=YOUR_EXISTING_BACKEND_IMAGE -t plant-stream-api-check-backend:fixed .
```

Pass that new image to the runner. `Dockerfile.prebuilt` replaces `/app/app.jar`
with the current Maven-built jar, including its dependencies. The optional
`backend-image.override.yml` can also select this image for the normal demo via
`API_CHECK_BACKEND_IMAGE` and `docker compose ... --no-build`.

## Interpreting load results

`--requests` is the measured request count **per concurrency level**, in addition
to explicit warm-up. The workload mixes valid API reads across both solutions.
Every measured response must have correct status, JSON envelope and real source;
critical inventory/forecast/OEE values are checked as well. Reports contain error
counts, statuses, throughput, p50/p95/p99/max latency and per-endpoint p95.

`--max-p95-ms N` adds an optional explicitly chosen latency budget; no production
SLA is assumed by default. This is closed-loop local HTTP read load, not a test
of Kafka/Spark throughput, simulated concurrent browser users or chart rendering.
