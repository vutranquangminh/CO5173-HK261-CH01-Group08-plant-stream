"""Real Spark/Cassandra regression; uses and drops a unique disposable keyspace.

docker compose -f docker-compose.dev.yml run --rm -e SPARK_MASTER=local[2] spark ../tests/supply_regression
"""
import json
import tempfile
import uuid
from datetime import datetime, timedelta
from pathlib import Path

from common.session import get_spark
from common.streaming import cassandra_writer
from common.supply_compute import compute_supply
from common.supply_state import EventJournal

FORECAST_SCHEMA = """material string, forecast_date date, forecast_qty double, ma7_daily double,
    qty_on_hand double, reorder_date date, lead_time_days int, generated_ts timestamp"""


def events(now):
    result = []
    for day in range(8):
        start = now-timedelta(days=7-day)
        sensor = {"ts": start.isoformat(), "seq_no": day+1, "line": "L1",
                  "machine_id": "L1-LABELER", "bottle_count": day*1100}
        result.append(("sensor-readings", "L1-LABELER", sensor))
        if day < 7:
            result.append(("production-plan", "L1", {
                "ts": start.isoformat(), "seq_no": day+1, "shift_date": start.date().isoformat(),
                "shift": "A", "line": "L1", "product": "WATER", "target_bottles": 1100}))
    result.append(("erp-inventory", "CAP", {"ts": now.isoformat(), "seq_no": 1, "material": "CAP",
                   "qty_on_hand": 10000, "qty_received": 0, "reorder_point": 2000, "lead_time_days": 2}))
    return result


def main():
    spark = get_spark("supply_regression")
    ks = "supply_it_"+uuid.uuid4().hex[:12]
    session = spark._jvm.com.datastax.spark.connector.cql.CassandraConnector.apply(
        spark.sparkContext._jsc.sc().conf()).openSession()
    journal = None
    try:
        session.execute(f"CREATE KEYSPACE {ks} WITH replication = {{'class':'SimpleStrategy','replication_factor':1}}")
        session.execute(f"""CREATE TABLE {ks}.material_forecast (material text, forecast_date date,
            forecast_qty double, ma7_daily double, qty_on_hand double, reorder_date date,
            lead_time_days int, generated_ts timestamp, write_ts timestamp,
            PRIMARY KEY ((material), forecast_date))""")
        now = datetime.fromisoformat("2026-10-30T00:00:00+07:00")
        bom = {p: {"CAP": {"qty_per_bottle": q, "unit": "piece"}} for p, q in (("WATER", 1), ("OTHER", 2))}
        batch = events(now)
        with tempfile.TemporaryDirectory(prefix="supply-regression-") as temporary:
            root = Path(temporary)
            journal = EventJournal(root/"journal.sqlite")

            def write():
                _, _, forecasts = compute_supply(spark, journal, root/"history.jsonl", bom, True)
                cassandra_writer("material_forecast", ks)(spark.createDataFrame(forecasts, FORECAST_SCHEMA), 0)
                return forecasts

            def read(day):
                return (spark.read.format("org.apache.spark.sql.cassandra")
                        .options(keyspace=ks, table="material_forecast").load()
                        .where(f"material='CAP' AND forecast_date='{day}'").collect()[0])

            journal.ingest(batch, batch_id=0)
            assert all(r["ma7_daily"] == 1100 for r in write())
            assert read(now.date()+timedelta(days=2))["ma7_daily"] == 1100

            # Simulate process death AFTER a successful sink write, BEFORE Kafka
            # checkpoint acknowledgement; durable receipt survives reopening.
            journal.close()
            journal = EventJournal(root/"journal.sqlite")
            assert journal.ingest(reversed(batch), batch_id=0) == (0, len(batch))
            assert all(r["ma7_daily"] == 1100 for r in write())
            assert (spark.read.format("org.apache.spark.sql.cassandra")
                    .options(keyspace=ks, table="material_forecast").load().count()) == 3

            old_plan = next(v for t, _, v in batch if t == "production-plan")
            correction = dict(old_plan, ts=now.isoformat(), seq_no=99, product="OTHER")
            journal.ingest([("production-plan", "L1", correction)], batch_id=1)
            write()
            assert abs(read(now.date()+timedelta(days=2))["ma7_daily"]-8800/7) < 1e-9

            # Advancing the clock without the next day's counters makes history
            # incomplete. The two overlapping forecast keys MUST retract old data.
            stock = dict(batch[-1][2], ts=(now+timedelta(days=1)).isoformat(), seq_no=2)
            journal.ingest([("erp-inventory", "CAP", stock)], batch_id=2)
            # The supply writer must explicitly retract nulls even when a caller
            # configured the session to leave null values unset globally.
            spark.conf.set("spark.cassandra.output.ignoreNulls", "true")
            assert all(r["ma7_daily"] is None for r in write())
            spark.conf.set("spark.cassandra.output.ignoreNulls", "false")
            unknown = read(now.date()+timedelta(days=2))
            assert unknown["ma7_daily"] is None and unknown["forecast_qty"] is None and unknown["reorder_date"] is None

            late_sensor = dict(batch[-2][2], ts=(now+timedelta(days=1)).isoformat(), seq_no=99, bottle_count=8800)
            late_plan = dict(old_plan, ts=now.isoformat(), seq_no=100, shift_date=now.date().isoformat())
            journal.ingest([("sensor-readings", "L1-LABELER", late_sensor),
                            ("production-plan", "L1", late_plan)], batch_id=3)
            assert all(r["ma7_daily"] == 1100 for r in write())
            assert read(now.date()+timedelta(days=2))["ma7_daily"] == 1100
        print(json.dumps({"passed": True, "scope": "real Spark + disposable Cassandra keyspace",
                          "checks": ["known mean", "crash/retry", "changed history", "known to null", "null to known"]}))
    finally:
        if journal is not None:
            journal.close()
        session.execute(f"DROP KEYSPACE IF EXISTS {ks}")
        session.close()
        spark.stop()


if __name__ == "__main__":
    main()
