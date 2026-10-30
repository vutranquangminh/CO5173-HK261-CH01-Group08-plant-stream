# Supply load tests (personal CI branch only)

This branch is a test harness. Do not merge it into main or the fullstack CI branch.
It loads the ERP plugin from a separate source checkout, records the tested SHA,
and measures acknowledged writes, unique validated reads, missing/duplicate
records, throughput, and p50/p95/p99 publish-to-observe latency. Assertions fail
on loss, duplicates, invalid values or timeout. It creates and removes only its
own random `nhatthien-load-*` topic; it never writes application topics/tables.

Push a change to `config.json` on this branch to run 10,000, 100,000 or 1,000,000
records. `rate: 0` removes pacing; otherwise throughput is capped by that rate.
The workflow also declares manual dispatch; GitHub may require a workflow on
the default branch before showing/enabling dispatch. Push is the supported
trigger without adding a personal workflow to main.

Local PowerShell example from repo root, with Kafka running:

```powershell
$env:PYTHONPATH = (Resolve-Path .worktrees/supply).Path
python .worktrees/load-test/tools/loadtest/kafka_supply.py --records 100000 --rate 10000 --output thien/load-100k.json
```

Install `kafka-python==2.3.3`. Default timeout is 300 seconds, configurable up to
1800. Run one test at a time. The Kafka job uses a fresh runner and only starts
Kafka. Its results establish transport behavior for ERP payloads.

The independent `supply-processing` job checks out `processing_ref` (default:
the integration branch), starts Cassandra and runs `spark/tests/supply_load.py`.
It measures the real SQLite journal, executor calculations for three lines and
forecast writes/readback with 10,000, 100,000 or 1,000,000 sensor records. It uses
a disposable random Cassandra keyspace and does not write application tables.
Results include the processing source SHA, stage timings and Python driver RSS.
Kafka transport, executor peak RSS and full-app capacity are outside that metric.
The job's source must contain the benchmark; absence fails rather than skips it.
