# Plant Stream backend

**Document version:** 0.2

**Last updated:** 2026-10-29

**Audience:** Developers and reviewers of issue #22.

## 1. Scope

Read-only API for BR1–BR8: Spring Boot 3.5.14, Java 17, Maven, MVC, Actuator and springdoc 2.8.17.
Four controller/service groups expose eleven routes for BR1–BR8; explore their schemas through Swagger UI.
The Cassandra repository uses the Apache Java driver with prepared queries and fixed table/keyspace names.
It does not compute BR metrics, write data or create tables. Schema initialization remains owned by
the existing repository scripts. `/actuator/health` reports application status, not pipeline readiness.

## 2. Run locally

Run from `app/backend/`, with JDK 17 selected by `JAVA_HOME` (`mvn -version` must report Java 17).

```bash
mvn -B -ntp test
mvn spring-boot:run -Dspring-boot.run.profiles=dev
```

PowerShell (select a JDK 17 installed on your machine):

```powershell
$env:JAVA_HOME = 'C:\Program Files (x86)\BellSoft\LibericaJDK-21'
mvn -version
mvn -B -ntp test
mvn spring-boot:run '-Dspring-boot.run.profiles=dev'
```

In a second terminal:

```powershell
curl.exe -i http://localhost:8080/actuator/health
curl.exe -i http://localhost:8080/v3/api-docs
```

Expect health `200 {"status":"UP"}`. Open `http://localhost:8080/swagger-ui/index.html` for Swagger UI.
The UI lists the business API paths and typed response schemas. Stop with Ctrl+C.

To explore without a running Cassandra, start the explicit mock profile:

```powershell
mvn spring-boot:run '-Dspring-boot.run.profiles=mock'
curl.exe 'http://localhost:8080/api/v1/production/lines/L1/oee?day=2026-10-29'
curl.exe 'http://localhost:8080/api/v1/supply/inventory?materials=CAP'
curl.exe 'http://localhost:8080/api/v1/supply/forecast?material=CAP&fromDate=2026-10-30&toDate=2026-11-01'
```

Mock fixtures are fixed to 2026-10-29 (forecasts from 2026-10-30), clearly marked `meta.source=mock`.
Mock solution B intentionally has no seeded rows. It returns empty/missing data, never copies solution A.
The mock fixture is not evidence of a running Kafka/Spark pipeline or correct business calculations.

## 3. Configuration

- `SERVER_PORT` defaults to 8080.
- Activate `dev` explicitly using `SPRING_PROFILES_ACTIVE=dev` or the Maven option above.
- In dev, `APP_CORS_ALLOWED_ORIGINS` accepts a comma-separated exact origin list. Defaults:
  `http://localhost:4200,http://127.0.0.1:4200`; read-only API GET/OPTIONS, no credentials.
- Without dev, Swagger/OpenAPI are disabled and no cross-origin API access is configured.
- Only the health actuator endpoint is exposed, without internal details.
- CORS applies to `/api/**`; it is browser policy, not authentication or authorization.
- Default data source is Cassandra: `CASSANDRA_HOST=localhost`, `CASSANDRA_PORT=9042`,
  `CASSANDRA_LOCAL_DATACENTER=datacenter1`. Dev keeps the real source; mock switches explicitly.
- A/B API inputs select only `plant` / `plant_b`. A connection is created lazily for the first query;
  source failures return HTTP 503 and never switch to mock. Tables must already exist.
- Inventory requires 1–20 unique `materials` inputs. Forecast requires a material and a 1–3 day range.
  Series require entity/day and enforce 1–500 rows; truncated results carry `hasMore`.

## 4. Validation

`mvn test` runs HTTP, validation, mapping, service and failure tests without a database.
`StarterHttpTest` also checks health JSON, Swagger and allowed/rejected CORS requests using a test-only route.

Each test follows Given / When / Then with a descriptive
`givenCondition_whenAction_thenExpectedOutcome` method name. Keep setup/stubbing,
the action, and assertions in separate sections. Mockito tests use
`given(...).willReturn(...)` / `willThrow(...)` and `then(...).should(...)`.
Parameterized scenarios include the route or solution in their reported name.

With Docker Desktop running:

```powershell
mvn -B -ntp -Pintegration verify
```

The integration profile starts an isolated Cassandra 4.1 Testcontainer, applies the actual
`cassandra/keyspaces.cql` and `cassandra/tables.cql` from this repository to `plant` and `plant_b`,
seeds rows and checks real API reads. It covers solution isolation, repair-plan versions, alert clustering,
maps/dates/nulls, limits, range bounds and missing rows. A missing Docker engine fails this check;
integration tests are not silently skipped. Surefire and Failsafe reject a run with no matching tests.

Test reports are under `target/surefire-reports/` and `target/failsafe-reports/`.
Docker test containers are removed after the test run. Build artifacts under `target/` are ignored.

### JaCoCo coverage

```powershell
# Unit/API coverage, no database required
mvn -B -ntp clean test
python tools/coverage_summary.py --unit-only

# Unit + real Cassandra coverage and enforced gate (Docker required)
mvn -B -ntp -Pintegration clean verify
python tools/coverage_summary.py
```

Reports include HTML and XML:

| Scope | HTML report | XML report |
|---|---|---|
| Unit/API | `target/site/jacoco-unit/index.html` | `target/site/jacoco-unit/jacoco.xml` |
| Cassandra integration | `target/site/jacoco-integration/index.html` | `target/site/jacoco-integration/jacoco.xml` |
| Combined | `target/site/jacoco/index.html` | `target/site/jacoco/jacoco.xml` |

Surefire and Failsafe use separate JaCoCo agents/data files, merged after integration
tests. One reusable JVM per suite replaces its data on each run; `clean` also removes
stale classes/reports. No production classes or packages are excluded from coverage.
The integration profile enforces combined **line >= 90%** and **branch >= 80%**;
properties `jacoco.line.minimum` and `jacoco.branch.minimum` define these floors.
Unit-only coverage is reported separately and does not claim database coverage.

Personal CI on `plant-stream/nhatthien/ci/fullstack` runs the full Maven lifecycle,
requires nonempty agent data and passing/non-skipped unit and Cassandra reports,
and publishes coverage tables in the job summary. Download the unit/Cassandra
artifacts to open the HTML report or inspect XML/exec files, including on failed
checks when files are available. The existing backend quality gate requires this
coverage job to succeed. Reports under `target/` are never committed.

Agent setup and merging follow the [JaCoCo Maven plugin documentation](https://www.jacoco.org/jacoco/trunk/doc/maven.html).

## 5. Limits

Repair plans can be partially visible while Spark writes the newest version; the current schema has no
completion marker. Alerts return all kinds for one target/day, without inferring resolution state.
Material units, BOM, shortage value semantics, and forecast rules remain producer contracts.
The HTTP layer returns stored results only. Browser polling/source-switch behavior belongs to frontend tests.
Authentication, Angular UI, Compose app services and the personal GitHub Actions workflow are separate tasks.

Reference: [Spring Boot 3.5 requirements](https://docs.spring.io/spring-boot/3.5/system-requirements.html)
and [springdoc documentation](https://springdoc.org/).
