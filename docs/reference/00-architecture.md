# Architecture

**Document version:** 1.0

**Last updated:** 2026-10-29

**Audience:** Every Group 8 member; reviewers and graders

plant-stream simulates a beverage bottling plant (3 lines x 4 machines), streams its data through Kafka, computes
8 business requirements (BRs) with Spark Structured Streaming, stores the results in Cassandra and shows them in a
Spring Boot web app. Everything is Java 17, built with Maven and run with Docker Compose.

## 1. Data Flow

```mermaid
flowchart LR
  sim["Simulator<br/>simulator/"] -->|"5 topics"| kafka[("Kafka")]
  kafka --> jobsA["Spark jobs<br/>RUN_MODE=stream"]
  kafka --> jobsB["Spark jobs<br/>RUN_MODE=batch, every 10 min"]
  jobsA --> cassA[("Cassandra<br/>keyspace plant")]
  jobsB --> cassB[("Cassandra<br/>keyspace plant_b")]
  kafka --> raw["raw_to_parquet"] --> bronze[("Parquet Bronze<br/>data/raw")]
  bronze --> gold["gold_daily"] --> goldp[("Parquet Gold<br/>data/gold")]
  cassA --> app["Spring Boot app<br/>app/"]
  cassB --> app
```

- **Solution A** (streaming): jobs run continuously with a 5-second trigger and write keyspace `plant`; latency is
  seconds.
- **Solution B** (scheduled batch): the same job classes with `RUN_MODE=batch` (`availableNow`) run every
  10 minutes and write keyspace `plant_b`; latency is about 10 minutes. Only the trigger differs.
- **Bronze and Gold**: raw topics land in hourly Parquet; the Gold layer aggregates them into a daily star schema
  for BR8 and the report (#31).

## 2. Components

| Component        | Technology                        | Location                    | Owner              |
| ---------------- | --------------------------------- | --------------------------- | ------------------ |
| Simulator        | Java, Kafka client                | `simulator/`                | Trịnh Hoàng Anh    |
| Topic contracts  | JSON Schema, sample files         | `contracts/`, `Schemas.java` | Trịnh Hoàng Anh   |
| Message broker   | Apache Kafka 3.8 (KRaft)          | `docker-compose.dev.yml`    | Trịnh Hoàng Anh    |
| Processing       | Spark 3.5 Structured Streaming (Java) | `spark/`                | @vutranquangminh   |
| Storage          | Apache Cassandra 4.1, Parquet     | `cassandra/`, `data/`       | @vutranquangminh   |
| Web app          | Spring Boot 3                     | `app/`                      | @thien-nhat        |
| Evaluation       | Java, Spark batch                 | `eval/`                     | @banhca02          |

## 3. Business Requirements End to End

Job names marked *planned* follow the issues and may change with their PRs.

| BR  | Input topics or tables                                   | Spark job                            | Cassandra table(s)                       | Page        | Owner            |
| --- | -------------------------------------------------------- | ------------------------------------ | ---------------------------------------- | ----------- | ---------------- |
| BR1 | `sensor-readings`, `qc-results`                          | `br1_oee` (planned)                  | `oee_by_line`                            | Production  | Trịnh Hoàng Anh  |
| BR2 | `sensor-readings`                                        | BR2 stop detection (#6)              | `alerts`                                 | Production  | Trịnh Hoàng Anh  |
| BR3 | `sensor-readings`, `machine_baseline`                    | `br3_baseline`, `br3_machine_health` | `machine_baseline`, `machine_health`     | Maintenance | @vutranquangminh |
| BR4 | `machine_health`, `maintenance_log`                      | `br4_maintenance_log`, `br4_repair_plan` (hourly) | `maintenance_log`, `repair_plan` | Maintenance | @vutranquangminh |
| BR5 | `qc-results`                                             | `br5_defects` (planned)              | `defect_rate`, `defective_bottles`, `alerts` | QA      | @banhca02        |
| BR6 | `mes-batches`, `qc-results`, `sensor-readings`           | `br6_batch_trace` (planned)          | `batch_trace`                            | QA          | @banhca02        |
| BR7 | `erp-inventory`, `production-plan`, `sensor-readings`    | `br7_inventory` (planned)            | `inventory_now`, `alerts`                | Supply      | @thien-nhat      |
| BR8 | Gold `fact_material_daily`                               | `br8_forecast` (planned, hourly)     | `material_forecast`                      | Supply      | @thien-nhat      |

## 4. Shared Conventions

- **Event time:** every record carries `ts` (ISO-8601 with offset) and `seq_no`; windows use `ts`, never
  processing time.
- **Time zone:** `day` partition keys and shift boundaries use `Asia/Ho_Chi_Minh` in Spark and in the app.
- **Idempotent writes:** Cassandra upserts by primary key plus Spark checkpoints mean a replayed micro-batch never
  duplicates rows.
- **Latency:** time series rows carry `last_event_ts` and `write_ts`; latency is `write_ts - last_event_ts`.
- **Read-only app:** the web app only reads Cassandra; Spark jobs are the only writers.

## 5. Runtime

| Compose service   | Image                              | Started by                        |
| ----------------- | ---------------------------------- | --------------------------------- |
| `kafka`, `kafka-init` | `apache/kafka:3.8.1`           | `make up`                         |
| `cassandra`, `cassandra-init` | `cassandra:4.1`        | `make up`                         |
| `maven`           | `maven:3.9.9-eclipse-temurin-17`   | `make build`, `make test`         |
| `spark`           | `spark:3.5.3-java17`               | `make job JOB=<name>`             |
| `producer`        | `eclipse-temurin:17-jre`           | `make sample`                     |
| simulator, app, schedulers | added by #1, #3, #22      | `make demo` once they land        |

Maven modules today: `spark-jobs` and `tools`; `simulator`, `eval` and `app` are added to the root `pom.xml` by
their owners.

## 6. Further Reading

- `docs/reference/01-spark-jobs.md`: framework, job catalog, how to add a job
- `docs/reference/02-cassandra-data-model.md`: keyspaces, keys, one table per query
- `docs/onboarding/03-delivery-plan.md`: who does what, by when
