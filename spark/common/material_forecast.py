"""BR8: seven complete plant days, three constant-MA forecast days, reorder date."""
from datetime import datetime, time, timedelta
from math import floor

from common.supply_model import PLANT_TZ, consumption, counter_segments, event_time, validate_bom


def daily_history(sensors, plans, bom, as_of, segments=None):
    """Missing boundaries/lines are unknown; observed full zero days are valid zeros.

    Boundary counters give net production only if all resets were observed. This
    contract cannot detect an unobserved reset between samples.
    """
    validate_bom(bom)
    sensors = [s for s in sensors if event_time(s) <= as_of and s["machine_id"] == s["line"]+"-LABELER"]
    if segments is None:
        segments = counter_segments(sensors)
    bounds = {}
    for sensor in sensors:
        ts, line = event_time(sensor), sensor["line"]
        first, last = bounds.get(line, (ts, ts))
        bounds[line] = min(first, ts), max(last, ts)
    lines = {p["line"] for p in plans if event_time(p) <= as_of}
    materials = {m for entries in bom.values() for m in entries}
    result = {material: {} for material in materials}
    for ago in range(7, 0, -1):
        day = as_of.date()-timedelta(days=ago)
        start = datetime.combine(day, time.min, PLANT_TZ)
        end = start+timedelta(days=1)
        complete = bool(lines)
        for line in lines:
            first, last = bounds.get(line, (end, start))
            if first > start or last < end:
                complete = False
        # Late plan corrections are visible as-of this calculation, independent
        # of the historical day. Keep event publication time for plan versioning.
        values = consumption(segments, plans, bom, start, end, knowledge_as_of=as_of,
                             boundary_tolerance_seconds=2) if complete else None
        for material in materials:
            result[material][day] = None if values is None else values.get(material, 0.0)
    return result


def reorder_date(stock, mean, reorder_point, lead_time_days, today):
    if stock is None or mean is None:
        return None
    if stock <= reorder_point:
        return today
    if mean == 0:
        return None
    # Order before forecast stock reaches the reserve, allowing lead time.
    return today+timedelta(days=max(0, floor((stock-reorder_point)/mean-lead_time_days)))


def forecast_rows(inventory, sensors, plans, bom, as_of):
    history = daily_history(sensors, plans, bom, as_of)
    return forecast_from_history(inventory, history, as_of)


def forecast_from_history(inventory, history, as_of):
    rows = []
    for item in inventory:
        material = item["material"]
        days = list(history.get(material, {}).values())
        mean = sum(days)/7 if len(days) == 7 and all(d is not None for d in days) else None
        reorder = reorder_date(item["qty_on_hand"], mean, item["reorder_point"],
                               item["lead_time_days"], as_of.date())
        for ahead in range(1, 4):
            rows.append({"material": material, "forecast_date": as_of.date()+timedelta(days=ahead),
                         "forecast_qty": mean, "ma7_daily": mean, "qty_on_hand": item["qty_on_hand"],
                         "reorder_date": reorder, "lead_time_days": item["lead_time_days"], "generated_ts": as_of})
    return rows
