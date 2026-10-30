"""Load the real journal -> executor calculation -> Cassandra forecast path.

Uses a disposable keyspace. Kafka transport is deliberately measured separately.
SUPPLY_LOAD_RECORDS=10000|100000|1000000; prints one JSON result on success.
"""
import json
import os
import resource
import tempfile
import time
import uuid
from datetime import datetime, timedelta
from pathlib import Path

from common.session import get_spark
from common.streaming import cassandra_writer
from common.supply_compute import compute_supply
from common.supply_state import EventJournal


def load_events(now, records):
    for line in ("L1", "L2", "L3"):
        for day in range(8):
            start = now-timedelta(days=7-day)
            yield "sensor-readings", line+"-LABELER", {
                "ts": start.isoformat(), "seq_no": day+1, "line": line,
                "machine_id": line+"-LABELER", "bottle_count": day*86400}
            for shift in "ABC":
                yield "production-plan", line, {
                    "ts": start.isoformat(), "seq_no": day*3+"ABC".index(shift)+1,
                    "shift_date": start.date().isoformat(), "shift": shift,
                    "line": line, "product": "WATER", "target_bottles": 28800}
    seconds = (records+2)//3
    for index in range(records):
        line = "L"+str(index % 3+1)
        ts = now-timedelta(seconds=seconds-index//3)
        yield "sensor-readings", line+"-LABELER", {
            "ts": ts.isoformat(), "seq_no": index//3+1000, "line": line,
            "machine_id": line+"-LABELER", "bottle_count": (ts-(now-timedelta(days=7))).total_seconds()}
    yield "erp-inventory", "CAP", {"ts": now.isoformat(), "seq_no": 1, "material": "CAP",
        "qty_on_hand": 10000000, "qty_received": 0, "reorder_point": 2000, "lead_time_days": 2}


def main():
    records = int(os.getenv("SUPPLY_LOAD_RECORDS", "10000"))
    if records not in (10000, 100000, 1000000):
        raise ValueError("records must be 10000, 100000 or 1000000")
    spark = get_spark("supply_load")
    ks = "supply_load_"+uuid.uuid4().hex[:12]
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
        bom = {"WATER": {"CAP": {"qty_per_bottle": 1, "unit": "piece"}}}
        with tempfile.TemporaryDirectory(prefix="supply-load-") as temporary:
            root = Path(temporary)
            journal = EventJournal(root/"journal.sqlite")
            started = time.perf_counter()
            inserted, _ = journal.ingest(load_events(now, records), batch_id=0)
            ingest_seconds = time.perf_counter()-started
            started = time.perf_counter()
            rows, _, forecast = compute_supply(spark, journal, root/"history.jsonl", bom, True)
            compute_seconds = time.perf_counter()-started
            assert rows[0]["qty_on_hand"] == 10000000 and rows[0]["demand_next_8h"] == 86400
            assert len(forecast) == 3 and all(r["ma7_daily"] == 259200 for r in forecast)
            schema = """material string, forecast_date date, forecast_qty double, ma7_daily double,
                qty_on_hand double, reorder_date date, lead_time_days int, generated_ts timestamp"""
            started = time.perf_counter()
            cassandra_writer("material_forecast", ks)(spark.createDataFrame(forecast, schema), 0)
            sink_seconds = time.perf_counter()-started
            actual = (spark.read.format("org.apache.spark.sql.cassandra")
                      .options(keyspace=ks, table="material_forecast").load().collect())
            assert len(actual) == 3 and all(r["ma7_daily"] == 259200 for r in actual)
            result = {"passed": True, "scope": "journal + three executor line groups + real Cassandra; excludes Kafka",
                      "sensor_records": records, "accepted_events": inserted,
                      "ingest_seconds": ingest_seconds, "compute_seconds": compute_seconds,
                      "sink_seconds": sink_seconds,
                      "peak_driver_python_rss_mib": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss/1024,
                      "expected_ma7": 259200}
            print(json.dumps(result))
    finally:
        if journal is not None:
            journal.close()
        session.execute(f"DROP KEYSPACE IF EXISTS {ks}")
        session.close()
        spark.stop()


if __name__ == "__main__":
    main()
