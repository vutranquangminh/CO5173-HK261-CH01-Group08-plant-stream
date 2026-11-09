# Linux BR1–BR8 demo

Run from a clone or extracted source ZIP. Requirements: Linux, Docker Engine with Compose v2, Python 3.10+ with venv (`python3-venv` on Debian/Ubuntu), permission to use Docker, internet for first builds and at least 8 GB for Docker. No Windows worktree, prebuilt image, host JDK or host Node is required.

```bash
chmod +x start.sh stop.sh
./start.sh --check
./start.sh
./stop.sh
```

After the first build, `--no-build` reuses the JAR/images. `--no-tools` skips Kafka Console. `PLANT_STREAM_PROJECT` changes the Compose project (default `plant-stream`); use the same value to stop. `BACKEND_PORT` changes the direct backend port (default 18081). Other required ports: 4310, 8088, 8089, 4041, 9092, 9042.

| UI | URL |
| --- | --- |
| Eight guided steps | http://localhost:4310/?view=walkthrough |
| Python controls and source records | http://localhost:4310/simulator |
| Kafka Console | http://localhost:8089 |
| Spark jobs / SQL / Structured Streaming | http://localhost:4041 |
| Cassandra results / history | http://localhost:4310/cassandra and /history |
| Angular | http://localhost:8088 |

The observer starts before processing bootstrap finishes; controls unlock when A has fresh results for all eight BRs. Each step contains an action, expected output, actual values, explanation and Angular. BR4 waits for a batch cycle; BR6 waits for a completed 60-second MES batch; BR7/8 compare two actions.

Python publishes five Kafka topics; Java Spark calculates the results. A runs streaming jobs together. B drains independent checkpoints sequentially, refreshes A's BR4 plan, then waits 90 seconds. Baselines are initialized once from the same raw seed. Only L1 is simulated. Seven daily totals initially give MA7=1100/day; recent synthetic sensor/QC/MES and maintenance inputs bootstrap the remaining features. Python normal speed is 6 bottles/second; BR1 defaults to `RATED_SPEED=10`.

Spring sends metrics/alerts over SSE, sampling Cassandra every two seconds for active selections. Compact changed history summaries are recorded at most once/ten seconds with seven-day TTL. This is not CDC. The observer maintains A/B subscriptions for all four dashboard sections.

Runtime configuration/PID/evidence: `data/live-demo/`. Per-run Bronze/checkpoints/maintenance: `data/live/<run_id>/`. Both are Git-ignored. `stop.sh` verifies ownership, stops the run's Spark workers and named Compose stacks, and retains volumes/history. The Linux observer detaches from its launching shell. If bootstrap fails, inspect the run's `startup.log` and `server.stderr.log`, then stop before restarting.

```bash
python -m unittest discover -s tools/live_demo -p 'test_*.py'
python tools/package_source.py --output data/releases/plant-stream-source.zip
```

Packaging requires committed Git sources and excludes dependencies, builds, runtime data, caches, secrets and worktree metadata; executable shell bits are preserved. The extracted source ZIP starts without Git. Git is required only to create a new ZIP.
