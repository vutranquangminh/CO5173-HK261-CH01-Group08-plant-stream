# Getting Started

**Document version:** 1.0

**Last updated:** 2026-10-29

**Audience:** Every Group 8 member setting up a machine

This guide takes a new machine from nothing to a passing `make demo`, then shows where your code goes. Read
`docs/onboarding/01-reviewable-delivery.md` before your first branch.

## 1. Tools

| Tool                    | Needed for                         | Notes                                                                  |
| ----------------------- | ---------------------------------- | ---------------------------------------------------------------------- |
| Docker Desktop          | Everything (`make` runs in Docker) | Give it at least 6 GB of memory (Kafka, Cassandra and Spark together)  |
| Git and a GitHub account | Cloning, branches, pull requests  | Accept the repository invitation first                                 |
| GNU Make                | `make` targets                     | Preinstalled on macOS and Linux; on Windows use WSL 2                  |
| JDK 17 (Temurin)        | IDE work only                      | Spark 3.5 runs up to Java 17; do not use 21                            |
| Maven 3.9               | IDE work only                      | `make build` and `make test` already run Maven in a container          |
| IntelliJ IDEA           | Recommended IDE                    | Open the root `pom.xml` as a project                                   |

## 2. First Run

```bash
git clone https://github.com/vutranquangminh/CO5173-HK261-CH01-Group08-plant-stream.git plant-stream
cd plant-stream
make demo        # builds the Java modules, starts Kafka and Cassandra, publishes 90 s of data, runs template_job
make clean       # removes containers, volumes, checkpoints, Parquet and build output
```

The first `make demo` downloads Docker images, Maven dependencies and the Spark connectors (about 10 minutes);
later runs take 3 to 4 minutes. It ends with the row count of `plant.sensor_minute` (12 machines x the number of
minutes the sample covered, e.g. 24 or 36).

Keep the clone under your home directory: Docker Desktop cannot mount folders outside its shared paths, and the
containers then see empty directories.

## 3. Where Your Code Goes

| Work                       | Location                                                     | Register it in                       |
| -------------------------- | ------------------------------------------------------------ | ------------------------------------ |
| Spark job for a BR         | `spark/src/main/java/vn/edu/hcmut/plantstream/spark/jobs/`   | `Main.JOBS` (job name for `make job`) |
| Unit test of a job         | `spark/src/test/java/vn/edu/hcmut/plantstream/spark/jobs/`   | Picked up by `make test`             |
| Cassandra table            | `cassandra/tables.cql`                                       | Applied by `make up`                 |
| Simulator and generators   | `simulator/` (new Maven module)                              | `<modules>` of the root `pom.xml`    |
| Web app pages              | `app/` (Spring Boot Maven module)                            | `<modules>` of the root `pom.xml`    |
| Evaluation code and results | `eval/` (Maven module), results in `eval/results/`          | `<modules>` of the root `pom.xml`    |
| Report sections            | `report/`                                                    | `report/README.md`                   |

Copy `jobs/TemplateJob.java` and `TemplateJobTest.java` to start a job; `docs/reference/01-spark-jobs.md` has the
details and `docs/reference/02-cassandra-data-model.md` the table conventions.

## 4. Everyday Commands

| Command                                          | Does                                                           |
| ------------------------------------------------ | -------------------------------------------------------------- |
| `make up` / `make down`                          | Start or stop Kafka and Cassandra (data kept)                  |
| `make build` / `make test`                       | Compile the Java modules / compile and run unit tests          |
| `make sample DURATION=120`                       | Publish fake sensor-readings (`SAMPLE_ARGS="--degrade L1-CAPPER"`) |
| `make job JOB=<name>`                            | Run a Spark job once (`RUN_MODE=stream` keeps it running)      |
| `make check TABLE=<table>` / `make cqlsh`        | Row count and first rows / interactive CQL shell               |
| `make clean`                                     | Reset everything                                               |

## 5. Ports

| Service              | Host address     | Inside compose    |
| -------------------- | ---------------- | ----------------- |
| Kafka                | `127.0.0.1:9092` | `kafka:29092`     |
| Cassandra            | `localhost:9042` | `cassandra:9042`  |
| Spark UI             | `localhost:4040` | with `docker compose ... run --service-ports spark <job>` |
| Web app (Spring Boot) | `localhost:8080` | `app:8080` (#22)  |

## 6. Troubleshooting

| Symptom                                                | Fix                                                                                     |
| ------------------------------------------------------ | --------------------------------------------------------------------------------------- |
| Containers exit or Cassandra never becomes healthy     | Raise Docker Desktop memory to 6 GB or more                                             |
| A host client cannot reach Kafka at `localhost:9092`   | Use `127.0.0.1:9092`; `localhost` may resolve to IPv6 `::1`                             |
| `missing spark/target/spark-jobs.jar`                  | `make build`                                                                            |
| `unknown job` with a list of jobs                      | Register the job in `Main.JOBS`                                                         |
| Spark refuses to start a job after a logic change      | Delete `checkpoints/<keyspace>/<job>/` (incompatible state)                             |
| `Scala module 2.15.x requires Jackson Databind ...`    | Do not manage Jackson in the root `pom.xml`; Spark 3.5 needs Jackson 2.15               |
| Containers see an empty repository                     | Move the clone under your home directory                                                |
