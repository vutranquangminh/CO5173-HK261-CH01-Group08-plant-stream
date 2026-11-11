"""Check both Java supply jobs in continuous mode against an initialized demo stack."""
import argparse
import json
import subprocess
import time
import uuid
from datetime import date, timedelta
from pathlib import Path


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--day", default=date.today().isoformat())
    args = parser.parse_args()
    day = date.fromisoformat(args.day)
    root = Path(__file__).resolve().parents[1]
    compose = ["docker", "compose", "-f", str(root / "docker-compose.dev.yml")]

    def run(command, **kwargs):
        return subprocess.run(command, cwd=root, check=True, **kwargs)

    def read(table, columns, condition):
        query = "SELECT JSON " + columns + " FROM plant." + table + " WHERE " + condition + ";"
        result = run([*compose, "exec", "-T", "cassandra", "cqlsh", "-e", query], capture_output=True, text=True)
        for line in result.stdout.splitlines():
            if line.strip().startswith("{"):
                return json.loads(line.strip())
        raise RuntimeError("Run the supply demo first: no " + table + " row")

    def inventory():
        return read("inventory_now", "qty_on_hand,demand_next_8h,write_ts", "material='CAP'")

    def forecast():
        return read("material_forecast", "ma7_daily,write_ts",
                    "material='CAP' AND forecast_date='" + (day + timedelta(days=1)).isoformat() + "'")

    before = inventory(), forecast()
    names = []
    try:
        for job in ["material_shortage", "material_forecast"]:
            name = "supply-stream-check-" + uuid.uuid4().hex[:12]
            run([*compose, "run", "--rm", "--no-deps", "-d", "--name", name,
                 "-e", "RUN_MODE=stream", "-e", "KEYSPACE=plant", "-e", "SPARK_MASTER=local[2]", "spark", job])
            names.append(name)
        run([*compose, "run", "--rm", "--no-deps", "--entrypoint", "java", "simulator", "-cp",
             "/opt/app/simulator/target/plant-stream-simulator.jar", "vn.edu.hcmut.plantstream.simulator.SupplyFixture",
             "--bootstrap", "kafka:29092", "--anchor", day.isoformat() + "T00:00:00+07:00"])
        deadline = time.monotonic() + 150
        while time.monotonic() < deadline:
            current = inventory(), forecast()
            if all(new["write_ts"] != old["write_ts"] for old, new in zip(before, current)):
                assert current[0]["qty_on_hand"] == 10000 and current[0]["demand_next_8h"] == 12000
                assert current[1]["ma7_daily"] == 1100
                for name in names:
                    assert run(["docker", "inspect", "--format", "{{.State.Running}}", name],
                               capture_output=True, text=True).stdout.strip() == "true"
                print("SUPPLY_STREAM_PASSED: both continuous Java queries wrote the replayed fixture correctly")
                break
            time.sleep(3)
        else:
            raise AssertionError("Continuous supply queries did not update both sinks")
    finally:
        for name in names:
            run(["docker", "stop", "-t", "20", name])


if __name__ == "__main__":
    main()
