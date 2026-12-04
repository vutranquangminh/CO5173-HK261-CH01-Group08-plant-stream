# Run and submit the main application

## Requirements and startup

Use Linux or WSL2 with Bash, Docker Engine and Compose v2. Allow at least 8 GB of Docker memory and internet
access for the first build. Host Java, Node, Maven and Python are not required.

```bash
bash start.sh --check
bash start.sh
# After use:
bash stop.sh
```

`start.sh` builds `simulator/` and `spark/` with Maven in Docker and builds the backend/frontend Dockerfiles
from source. It creates the five Kafka topics and both Cassandra keyspaces, runs 90 seconds of the existing
Java normal scenario, drains those inputs into Bronze Parquet and computes BR3 baselines for `plant` and
`plant_b`. If `MAINT_PATH` is provided, the existing Java maintenance loader imports that file for both.
Startup stops on any build, initialization or baseline error. A failed start may leave containers for log
inspection; run `stop.sh` before retrying. A running or partially running stack is rejected to avoid duplicate
producers or rebuilding JARs while Spark is using them.

After initialization, the existing Java `demo.yaml` scenario runs for 15 minutes. A streams BR1/2/3/5/6/7/8
and raw Parquet; BR4 runs every five minutes after a two-minute initial delay. B runs the same eight BRs
sequentially in batch mode every five minutes after its initial delay. It uses `plant_b` and independent
checkpoints. Startup completion means processes have been launched, not that every BR has already produced
a result. Inspect logs for query and batch failures; the schedulers report failures and retry on the next cycle.

Open Angular at http://localhost:8088 and Spark A at http://localhost:4041. The direct backend is at
http://localhost:18081. The previous auxiliary server at port 4310 is removed.

```bash
docker compose -p plant-stream -f docker-compose.dev.yml -f docker-compose.app.yml --profile demo --profile app ps -a
docker compose -p plant-stream -f docker-compose.dev.yml -f docker-compose.app.yml --profile demo --profile app logs --tail 100 demo-streams demo-batch demo-batch-b
```

## Inputs and limitations

The Java simulator provides synthetic sensor, QC, MES, inventory and plan events; this is not plant production
data. BR6 requires a completed MES batch (look up its actual ID in the simulator output/data). BR3 uses a
baseline computed from Bronze input by default; for evaluated measurements, provide a suitable healthy seed
instead of recalibrating against mixed historical scenarios. Set `SEED_PATH` to a Parquet path inside
`/opt/app` (the repository mount) and optionally `MAINT_PATH` to a CSV/Parquet maintenance file. Missing
maintenance history is handled by BR4's existing "no maintenance record" rule; no maintenance records are
invented by the launcher.

BR8 requires seven complete plant days. A fresh 15-minute run does not meet that condition. Supply the
historical inputs used in the report or explicitly run the existing controlled Java `SupplyFixture` as a
separate experiment (see `tools/demo_supply.py`). Do not describe that fixture as collected history or mix
its counter identities with a live run when claiming correctness. The launcher does not inject it silently.
The removed Python demo's expected values (6 bottles/s, stock 10k, MA7=1100) do not describe the main scenario.

`bash start.sh --no-build` reuses this checkout's built simulator/Spark JARs and Compose-built app images.
Run without this flag for a source submission verification. `PLANT_STREAM_PROJECT` changes the Compose project;
use the same value with stop, logs and other commands. `BACKEND_PORT` defaults to 18081. Application and Kafka
ports remain fixed; two stacks cannot run concurrently on those ports. `stop.sh` checks checkout ownership,
stops all selected-project containers including one-off jobs, and retains volumes, checkpoints and source data.
It does not manage an old Python observer or its separately named Spark containers: stop a legacy demo using
its original launcher before switching branches.

`make demo`/`make down` delegate to the same launchers. Advanced schedule overrides are
`DEMO_REPAIR_SECONDS`, `DEMO_B_SECONDS` and `DEMO_BATCH_INITIAL_DELAY` (seconds). They are not benchmark results.

## Source submission

Include `app/`, `spark/`, `simulator/`, `cassandra/`, `contracts/`, the Maven POMs, Dockerfiles, Compose files,
Makefile, launchers and their `tools/stack.sh` helper. Retain the other tools used by the project, evaluation
and contract checks. Include the report's input samples or clear acquisition/generation instructions.

Exclude `.git/`, worktrees, `node_modules/`, `target/`, caches, virtual environments, logs, secrets, checkpoints
and run output. Do not include the removed `tools/live_demo/` or `tools/package_source.py`. A ZIP exported from
the reviewed commit can be created with Git itself:

```bash
git archive --format=zip --prefix=CH01_Group08_Source/ --output=../CH01_Group08_Source.zip HEAD
```

Git archive contains only tracked committed files. Verify the ZIP by extracting it into a clean directory,
providing the documented inputs, and running the build/start/stop commands. Report, slides and video should
describe the same Java pipeline and identify synthetic inputs and any unavailable BR results honestly.
