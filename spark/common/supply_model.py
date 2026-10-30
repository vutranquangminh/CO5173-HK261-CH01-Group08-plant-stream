"""Deterministic BR7 calculations, independent of Spark and storage."""
from collections import defaultdict
from datetime import date, datetime, time, timedelta, timezone
from math import isfinite
from typing import NamedTuple

PLANT_TZ = timezone(timedelta(hours=7))
SHIFT_HOURS = {"A": 0, "B": 8, "C": 16}


class CounterSegment(NamedTuple):
    line: str
    start: datetime
    end: datetime
    bottles: float
    reset: bool = False


def event_time(value: dict) -> datetime:
    ts = datetime.fromisoformat(value["ts"])
    if ts.utcoffset() is None:
        raise ValueError("event ts requires an offset")
    return ts.astimezone(PLANT_TZ)


def version(value: dict) -> tuple:
    return event_time(value), value["seq_no"]


def latest(values, key):
    result = {}
    for value in values:
        identity = key(value)
        if identity not in result or version(value) > version(result[identity]):
            result[identity] = value
    return result


def validate_bom(bom: dict) -> dict:
    if not bom:
        raise ValueError("BOM must contain products")
    units = {}
    for product, materials in bom.items():
        if not product or not materials:
            raise ValueError("empty product or materials")
        for material, entry in materials.items():
            qty, unit = entry["qty_per_bottle"], entry["unit"]
            if isinstance(qty, bool) or not isfinite(qty) or qty <= 0 or not unit:
                raise ValueError("BOM quantities must be positive with explicit units")
            if material in units and units[material] != unit:
                raise ValueError("material units must agree across products")
            units[material] = unit
    return bom


def plan_versions(plans, as_of):
    return latest((p for p in plans if event_time(p) <= as_of),
                  lambda p: (p["shift_date"], p["shift"], p["line"]))


def demand_next_8h(plans, bom, as_of):
    """Uniform planned rate within each eight-hour shift, across all known lines."""
    demand = defaultdict(float)
    for plan in plan_versions(plans, as_of).values():
        day = date.fromisoformat(plan["shift_date"])
        start = datetime.combine(day, time(SHIFT_HOURS[plan["shift"]]), PLANT_TZ)
        end = start+timedelta(hours=8)
        overlap = max(0, (min(end, as_of+timedelta(hours=8))-max(start, as_of)).total_seconds())
        if overlap:
            for material, entry in bom[plan["product"]].items():
                demand[material] += plan["target_bottles"]*overlap/(8*3600)*entry["qty_per_bottle"]
    return dict(demand)


def counter_segments(sensors):
    """Use only LABELER per line. A lower counter starts a new observed reset epoch."""
    machines = defaultdict(list)
    identities = latest(sensors, lambda s: (s["machine_id"], s["seq_no"]))
    # A newer sequence can correct a counter point at an existing timestamp.
    # Keep one cumulative point rather than adding another production increment.
    deduped = latest(identities.values(), lambda s: (s["machine_id"], event_time(s)))
    for sensor in deduped.values():
        if sensor["machine_id"] == sensor["line"]+"-LABELER":
            machines[sensor["line"]].append(sensor)
    segments = []
    for line, values in machines.items():
        values.sort(key=version)
        for previous, current in zip(values, values[1:]):
            start, end = event_time(previous), event_time(current)
            if start == end:
                if previous["bottle_count"] != current["bottle_count"]:
                    raise ValueError("conflicting counters at the same event time")
                continue
            old, new = previous["bottle_count"], current["bottle_count"]
            if old < 0 or new < 0:
                raise ValueError("negative counter")
            segments.append(CounterSegment(line, start, end, new-old if new >= old else new, new < old))
    return segments


def consumption(segments, plans, bom, start, end, knowledge_as_of=None, boundary_tolerance_seconds=0):
    """Unknown if an observed increment straddles a required boundary/product change.

    Missing/ambiguous product attribution is unknown until a plan arrives.
    """
    amounts = defaultdict(float)
    versions = plan_versions(plans, knowledge_as_of or end)
    if end > start:
        active_lines = set()
        for plan in versions.values():
            shift_start = datetime.combine(date.fromisoformat(plan["shift_date"]),
                                           time(SHIFT_HOURS[plan["shift"]]), PLANT_TZ)
            if plan["target_bottles"] > 0 and shift_start < end and shift_start+timedelta(hours=8) > start:
                active_lines.add(plan["line"])
        for line in active_lines:
            observed = [(s[1], s[2]) for s in segments if s[0] == line]
            if not observed or min(t[0] for t in observed) > start or max(t[1] for t in observed) < end:
                return None
    for segment in segments:
        line, first, last, bottles = segment[:4]
        if last <= start or first >= end:
            continue
        overlap_start, overlap_end = max(start, first), min(end, last)
        if first < start < last or first < end < last:
            # Only short, bracketed intervals may be interpolated. No extrapolation
            # over missing telemetry. Inventory snapshots keep strict boundaries.
            if getattr(segment, "reset", False) or (last-first).total_seconds() > boundary_tolerance_seconds:
                return None
            bottles *= (overlap_end-overlap_start).total_seconds()/(last-first).total_seconds()
        if not bottles:
            continue
        # Product attribution needs every shift crossed by this counter interval.
        # For controlled day-boundary fixtures a single product in that line/day
        # is sufficient; mixed-product days require exact shift coverage.
        # An interval ending at midnight/shift end belongs to the preceding shift.
        attributed_end = overlap_end-timedelta(microseconds=1)
        day_plans = [p for (day, _, plan_line), p in versions.items()
                     if day == attributed_end.date().isoformat() and plan_line == line]
        products = {p["product"] for p in day_plans}
        if len(products) == 1:
            product = next(iter(products))
        else:
            shift = "ABC"[attributed_end.hour//8]
            matching = versions.get((attributed_end.date().isoformat(), shift, line))
            shift_start = datetime.combine(attributed_end.date(), time(SHIFT_HOURS[shift]), PLANT_TZ)
            if not matching or overlap_start < shift_start:
                return None
            product = matching["product"]
        if first < overlap_start or overlap_end < last:
            # Interpolating across a product change would invent material usage.
            for point in (first, last-timedelta(microseconds=1)):
                matching = versions.get((point.date().isoformat(), "ABC"[point.hour//8], line))
                if not matching or matching["product"] != product:
                    return None
        for material, entry in bom[product].items():
            amounts[material] += bottles*entry["qty_per_bottle"]
    return dict(amounts)


def inventory_rows(inventory, plans, sensors, bom, as_of):
    """Returns current material rows and deterministic shortage/status alerts.

    Safety stock is informational reorder_point, not added to physical demand.
    Missing stock/ambiguous counter boundaries stay unknown, never zero.
    """
    validate_bom(bom)
    snapshots = latest((i for i in inventory if event_time(i) <= as_of), lambda i: i["material"])
    demand = demand_next_8h(plans, bom, as_of)
    segments = counter_segments(s for s in sensors if event_time(s) <= as_of)
    recent = consumption(segments, plans, bom, as_of-timedelta(minutes=1), as_of)
    usage = {material: consumption(segments, plans, bom, event_time(snapshot), as_of)
             for material, snapshot in snapshots.items()}
    return inventory_from_usage(snapshots, demand, recent, usage, as_of)


def inventory_from_usage(snapshots, demand, recent, usage, as_of):
    """Build bounded material outputs after per-line consumption aggregation."""
    rows, alerts = [], []
    for material, snapshot in sorted(snapshots.items()):
        consumed = usage[material]
        stock = (None if consumed is None or event_time(snapshot) < as_of-timedelta(days=8)
                 else max(0.0, snapshot["qty_on_hand"]-consumed.get(material, 0.0)))
        required = demand.get(material, 0.0)
        row = {
            "material": material, "qty_on_hand": stock,
            "consumed_last_min": None if recent is None else recent.get(material, 0.0),
            "demand_next_8h": required, "hours_left": stock/(required/8) if stock is not None and required else None,
            "reorder_point": float(snapshot["reorder_point"]), "lead_time_days": snapshot["lead_time_days"],
            "last_event_ts": as_of,
        }
        rows.append(row)
        if stock is not None:
            shortage = max(0.0, required-stock)
            alerts.append({
                "target": material, "day": as_of.date(), "ts": as_of,
                "kind": "MATERIAL_SHORTAGE", "br": "BR7",
                "severity": "CRITICAL" if shortage else "INFO",
                "message": f"{material}: shortage {shortage:g}; stock {stock:g}; planned 8h demand {required:g}",
                "value": shortage, "threshold": 0.0,
            })
    return rows, alerts
