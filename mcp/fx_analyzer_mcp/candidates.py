"""File queue for AI candidate arrows on the Sub-PC chart."""
import math
import re
import uuid
from datetime import datetime
from decimal import Decimal

from .bridge import atomic_write
from .deltas import safe_key
from .storage import ValidationError, utc_timestamp


def candidate_status(bridge, source_id, chart_id, request_id):
    if not re.fullmatch(r"[a-f0-9]{32}", request_id):
        raise ValidationError("invalid arrow request ID")
    folder = bridge.chart_folder(source_id, chart_id) / "ai-arrows"
    for suffix, status in (("drawn", "drawn"), ("rejected", "rejected"), ("req", "pending")):
        if (folder / f"{request_id}.{suffix}").is_file():
            return {"request_id": request_id, "status": status}
    return {"request_id": request_id, "status": "not_found"}


def queue_candidate(bridge, source_id, chart_id, symbol, direction, at, price, color, size):
    safe_key(source_id)
    safe_key(chart_id)
    if not any(row["source_id"] == source_id and row["chart_id"] == chart_id and row["symbol"] == symbol
               for row in bridge.store.targets()):
        raise ValidationError("destination must match an observed chart and symbol")
    if direction not in ("up", "down"):
        raise ValidationError("direction must be up or down")
    if type(price) not in (int, float) or not 0 < price <= 1e18 or not math.isfinite(price):
        raise ValidationError("invalid price")
    if type(size) is not int or not 1 <= size <= 5:
        raise ValidationError("size must be 1..5")
    if color is None:
        color = "#34A853" if direction == "up" else "#E53935"
    if not re.fullmatch(r"#[0-9a-fA-F]{6}", color):
        raise ValidationError("color must be #RRGGBB")
    dt = datetime.fromisoformat(utc_timestamp(at))
    if not 2000 <= dt.year < 3000 or dt.microsecond:
        raise ValidationError("time must be in 2000..2999, with whole seconds")
    if any(ord(c) < 32 for c in symbol):
        raise ValidationError("invalid symbol")
    red, green, blue = (int(color[i:i+2], 16) for i in (1, 3, 5))
    price_text = format(Decimal(str(price)), "f")
    request_id = uuid.uuid4().hex
    row = "\t".join(map(str, (1, request_id, symbol, direction, int(dt.timestamp()),
                               price_text, red + 256 * green + 65536 * blue, size))).encode("utf-8")
    if len(row) > 512:
        raise ValidationError("arrow request too large")
    folder = bridge.chart_folder(source_id, chart_id) / "ai-arrows"
    atomic_write(folder / f"{request_id}.req", row)
    return {"request_id": request_id, "status": "pending", "source_id": source_id,
            "chart_id": chart_id, "symbol": symbol}
