"""Run Java Spark/Cassandra regression in a disposable keyspace; preserve plant/plant_b data."""
import re
import subprocess
import uuid
from pathlib import Path


def main():
    root = Path(__file__).resolve().parents[1]
    compose = ["docker", "compose", "-f", str(root / "docker-compose.dev.yml")]
    keyspace = "supply_it_" + uuid.uuid4().hex[:12]

    def cql(statement):
        subprocess.run([*compose, "exec", "-T", "cassandra", "cqlsh", "-e", statement], cwd=root, check=True)

    schema = (root / "cassandra/tables.cql").read_text(encoding="utf-8")
    tables = []
    for table in ["material_forecast"]:
        match = re.search(r"CREATE TABLE IF NOT EXISTS " + table + r"\s*\(.*?;", schema, re.S)
        if not match:
            raise RuntimeError("table schema missing: " + table)
        tables.append(match.group().replace("EXISTS " + table, "EXISTS " + keyspace + "." + table, 1))
    try:
        cql("CREATE KEYSPACE " + keyspace + " WITH replication = {'class':'SimpleStrategy','replication_factor':1};" + "\n".join(tables))
        subprocess.run([*compose, "run", "--rm", "--no-deps", "-e", "SPARK_MASTER=local[2]",
                        "-e", "SUPPLY_TEST_KEYSPACE=" + keyspace, "spark", "supply_regression"], cwd=root, check=True)
    finally:
        cql("DROP KEYSPACE IF EXISTS " + keyspace + ";")


if __name__ == "__main__":
    main()
