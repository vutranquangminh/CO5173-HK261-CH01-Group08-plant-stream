"""Partition supply history by production line; collect only small aggregate rows.

The SQLite coordinator is intentionally single-host. Its exported input must be
visible to executors at the same path (Compose shares /opt/app). This does not
turn the journal into a distributed state store.
"""
import json
from datetime import timedelta

from common.supply_model import (consumption, counter_segments, demand_next_8h,
                                 event_time, inventory_from_usage)


def keyed_event(encoded):
    topic, payload = json.loads(encoded)
    value = json.loads(payload)
    return value["line"], (topic, value)


def line_usage(group, snapshots, bom, as_of, include_forecast):
    line, events = group
    plans, sensors = [], []
    for topic, value in events:
        (plans if topic == "production-plan" else sensors).append(value)
    segments = counter_segments(sensors)
    history = {}
    if include_forecast:
        from common.material_forecast import daily_history
        history = daily_history(sensors, plans, bom, as_of, segments)
    return {
        "line": line,
        "demand": demand_next_8h(plans, bom, as_of),
        "recent": consumption(segments, plans, bom, as_of-timedelta(minutes=1), as_of),
        "usage": {m: consumption(segments, plans, bom, event_time(s), as_of) for m, s in snapshots.items()},
        "history": history,
    }


def sum_known(values):
    if any(v is None for v in values):
        return None
    return {material: sum(v.get(material, 0.0) for v in values)
            for material in {m for v in values for m in v}}


def combine_usage(parts, inventory, as_of, include_forecast):
    snapshots = {s["material"]: s for s in inventory}
    demand = sum_known([p["demand"] for p in parts])
    recent = sum_known([p["recent"] for p in parts])
    usage = {m: sum_known([p["usage"][m] for p in parts]) for m in snapshots}
    rows, alerts = inventory_from_usage(snapshots, demand, recent, usage, as_of)
    history = {}
    if include_forecast:
        for material in snapshots:
            history[material] = {}
            for ago in range(7, 0, -1):
                day = as_of.date()-timedelta(days=ago)
                values = [p["history"].get(material, {}).get(day) for p in parts]
                history[material][day] = (sum(values) if values and all(v is not None for v in values) else None)
    forecast = []
    if include_forecast:
        from common.material_forecast import forecast_from_history
        forecast = forecast_from_history(rows, history, as_of)
    return rows, alerts, forecast


def compute_supply(spark, journal, history_file, bom, include_forecast=False):
    as_of = journal.as_of()
    if as_of is None:
        return [], [], []
    inventory = journal.current_inventory()
    snapshots = {s["material"]: s for s in inventory}
    path = journal.export_history(history_file)
    # No retained sensor list is collected on the driver. The three line keys
    # execute independently; only material/day aggregates cross back to it.
    parts = (spark.sparkContext.textFile(path, minPartitions=3).map(keyed_event)
             .groupByKey(numPartitions=3)
             .map(lambda group: line_usage(group, snapshots, bom, as_of, include_forecast)).collect())
    return combine_usage(parts, inventory, as_of, include_forecast)
