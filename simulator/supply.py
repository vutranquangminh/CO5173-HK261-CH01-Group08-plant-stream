"""ERP/plan plugins: the caller owns the clock, sequencing and Kafka transport."""
from datetime import date, datetime
from math import isfinite

ERP = "erp-inventory"
PLAN = "production-plan"


def _timestamp(now: datetime) -> str:
    if now.tzinfo is None or now.utcoffset() is None:
        raise ValueError("event time must include a UTC offset")
    return now.isoformat(timespec="milliseconds")


def _quantity(value: float) -> float:
    if isinstance(value, bool) or not isfinite(value) or value < 0:
        raise ValueError("quantity must be finite and nonnegative")
    return float(value)


def _integer(value: int, minimum: int = 0) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or not minimum <= value <= 2**31 - 1:
        raise ValueError("integer outside supported range")
    return value


def inventory_event(now: datetime, seq_no: int, material: str, *, qty_on_hand: float,
                    qty_received: float = 0, reorder_point: float = 2000,
                    lead_time_days: int = 2) -> tuple[str, str, dict]:
    """Stock is an absolute snapshot INCLUDING receipts and consumption through now.

    qty_received describes the receipt already included in qty_on_hand; never add it again.
    Return (topic, Kafka key, value), ready for the core producer's serializer.
    """
    if not material or not material.strip():
        raise ValueError("material is required")
    return ERP, material, {
        "ts": _timestamp(now), "seq_no": _integer(seq_no, 1), "material": material,
        "qty_received": _quantity(qty_received), "qty_on_hand": _quantity(qty_on_hand),
        "reorder_point": _quantity(reorder_point), "lead_time_days": _integer(lead_time_days),
    }


def plan_event(now: datetime, seq_no: int, shift_date: date, shift: str, line: str,
               product: str, target_bottles: int) -> tuple[str, str, dict]:
    """One complete replacement for (shift_date, shift, line), including zero/cancellation."""
    if shift not in {"A", "B", "C"} or line not in {"L1", "L2", "L3"} or not product:
        raise ValueError("invalid shift, line or product")
    return PLAN, line, {
        "ts": _timestamp(now), "seq_no": _integer(seq_no, 1), "shift_date": shift_date.isoformat(),
        "shift": shift, "line": line, "product": product,
        "target_bottles": _integer(target_bottles),
    }
