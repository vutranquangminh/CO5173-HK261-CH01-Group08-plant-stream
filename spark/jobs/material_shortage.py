"""BR7: Kafka -> replayable local demo state -> inventory_now and alerts.

Usage: make job JOB=material_shortage RUN_MODE=batch KEYSPACE=plant
Requires the BOM configuration from issue #24 (or SUPPLY_BOM=/path/to/bom.json).
"""
import json
import os
from pathlib import Path

from common.config import CFG
from common.session import get_spark
from common.streaming import cassandra_writer, with_trigger
from common.supply_model import validate_bom
from common.supply_compute import compute_supply
from common.supply_state import EventJournal

JOB = "material_shortage"
INVENTORY_SCHEMA = """material string, qty_on_hand double, consumed_last_min double,
    demand_next_8h double, hours_left double, reorder_point double, lead_time_days int, last_event_ts timestamp"""
ALERT_SCHEMA = """target string, day date, ts timestamp, kind string, br string,
    severity string, message string, value double, threshold double"""


def run(include_forecast=False):
    if CFG.keyspace not in {"plant", "plant_b"}:
        raise ValueError("supply keyspace must be plant or plant_b")
    bom_file = Path(os.getenv("SUPPLY_BOM", str(Path(__file__).resolve().parents[2]/"simulator"/"bom.json")))
    bom = validate_bom(json.loads(bom_file.read_text(encoding="utf-8")))
    job = "material_forecast" if include_forecast else JOB
    spark = get_spark(job)
    root = Path(CFG.checkpoint_dir(job, "events"))
    journal = EventJournal(root/"journal.sqlite")
    max_batch = int(os.getenv("SUPPLY_MAX_BATCH", "100000"))

    def process(batch, batch_id):
        # limit caps Kafka input per microbatch, while the iterator avoids a second
        # unbounded collect. Non-LABELER sensor traffic is discarded in the journal.
        events = ((r.topic, r.key, json.loads(r.value)) for r in batch.toLocalIterator())
        inserted, duplicates = journal.ingest(events, batch_id=batch_id)
        as_of = journal.as_of()
        if as_of is None:
            return
        rows, alerts, forecast = compute_supply(spark, journal, root/"history.jsonl", bom, include_forecast)
        if rows and not include_forecast:
            cassandra_writer("inventory_now")(spark.createDataFrame(rows, INVENTORY_SCHEMA), batch_id)
        if alerts and not include_forecast:
            cassandra_writer("alerts")(spark.createDataFrame(alerts, ALERT_SCHEMA), batch_id)
        if include_forecast:
            schema = """material string, forecast_date date, forecast_qty double, ma7_daily double,
                qty_on_hand double, reorder_date date, lead_time_days int, generated_ts timestamp"""
            if forecast:
                cassandra_writer("material_forecast")(spark.createDataFrame(forecast, schema), batch_id)
        journal.prune(as_of)
        print(f"{job} batch={batch_id} new={inserted} replay={duplicates} inventory={len(rows)} alerts={len(alerts)}")

    try:
        raw = (spark.readStream.format("kafka")
               .option("kafka.bootstrap.servers", CFG.kafka_bootstrap)
               .option("subscribe", "erp-inventory,production-plan,sensor-readings")
               .option("startingOffsets", CFG.starting_offsets)
               .option("maxOffsetsPerTrigger", max_batch).load()
               .selectExpr("topic", "CAST(key AS STRING) AS key", "CAST(value AS STRING) AS value"))
        query = with_trigger(raw.writeStream.queryName(job).foreachBatch(process)
                             .option("checkpointLocation", str(root/"offsets"))).start()
        query.awaitTermination()
    finally:
        journal.close()
        spark.stop()


if __name__ == "__main__":
    run()
