"""Idempotent market observations produced after an n8n review."""
import json
import math
import sqlite3
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path
from statistics import median

TIMEFRAMES = ("M15", "H1", "H4")
LOOKBACK = 10
RANGE_MULTIPLIER = 2
SCHEMA = """CREATE TABLE IF NOT EXISTS market_alerts (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    event_key TEXT NOT NULL UNIQUE,
    payload TEXT NOT NULL
)"""


def utc(value):
    if not isinstance(value, str):
        raise ValueError("Expected an observation timestamp")
    stamp = datetime.fromisoformat(value)
    if stamp.tzinfo is None:
        raise ValueError("Observation timestamp has no offset")
    return stamp.astimezone(timezone.utc).isoformat()


def closed_bars(series):
    by_time = {}
    for bar in series:
        if bar.get("is_closed") is not True:
            continue
        high, low, close = (bar.get(key) for key in ("high", "low", "close"))
        if any(type(value) not in (float, int) or not math.isfinite(value) for value in (high, low, close)):
            continue
        if not low <= close <= high:
            continue
        by_time[utc(bar.get("open_time"))] = (high, low, close)
    return sorted(by_time.items(), reverse=True)


def detect(context):
    if not isinstance(context, dict) or not isinstance(context.get("charts"), list):
        raise ValueError("Missing chart observations")
    observed_at = utc(context.get("read_at"))
    for chart in context["charts"]:
        if chart.get("freshness") != "ready":
            continue
        identity = {key: chart.get(key) for key in ("source_id", "chart_id", "symbol")}
        if any(not isinstance(value, str) or not value or len(value) > 255 for value in identity.values()):
            continue
        for frame in TIMEFRAMES:
            bars = closed_bars(chart.get("bars", {}).get(frame, []))
            if len(bars) <= LOOKBACK:
                continue
            candle_time, (high, low, close) = bars[0]
            previous = [row for _, row in bars[1:LOOKBACK + 1]]
            upper = max(row[0] for row in previous)
            lower = min(row[1] for row in previous)
            typical = median(row[0] - row[1] for row in previous)
            details = []
            if close > upper:
                details.append(("range_break_up", "確定足の終値が直前10本の高値を上抜け", {"close": close, "level": upper}))
            elif close < lower:
                details.append(("range_break_down", "確定足の終値が直前10本の安値を下抜け", {"close": close, "level": lower}))
            if typical > 0 and high - low >= RANGE_MULTIPLIER * typical:
                details.append(("wide_range", "確定足の値幅が直前10本の中央値の2倍以上",
                                {"range": high - low, "median_range": typical}))
            for kind, reason, metrics in details:
                key = json.dumps([*identity.values(), frame, candle_time, kind], separators=(",", ":"))
                yield key, {
                    "symbol": identity["symbol"], "timeframe": frame, "bar_open_at": candle_time,
                    "observed_at": observed_at, "kind": kind, "reason": reason, "metrics": metrics,
                }


def record_alerts(database, context):
    events = [(key, json.dumps(event, ensure_ascii=False, allow_nan=False)) for key, event in detect(context)]
    if not events:
        return {"detected": 0, "inserted": 0}
    with closing(sqlite3.connect(database, timeout=10)) as db, db:
        db.execute(SCHEMA)
        db.executemany("INSERT OR IGNORE INTO market_alerts(event_key, payload) VALUES(?,?)", events)
        return {"detected": len(events), "inserted": db.total_changes}


def list_alerts(database: Path, after_id: int, limit: int):
    if type(after_id) is not int or not 0 <= after_id <= 2**63 - 1:
        raise ValueError("after_id must be a non-negative SQLite integer")
    if type(limit) is not int or not 1 <= limit <= 100:
        raise ValueError("limit must be 1..100")
    if not database.is_file():
        return {"alerts": [], "next_after_id": after_id, "has_more": False}
    with closing(sqlite3.connect(database.resolve().as_uri() + "?mode=ro", uri=True, timeout=5)) as db:
        rows = db.execute("SELECT id,payload FROM market_alerts WHERE id>? ORDER BY id LIMIT ?",
                          (after_id, limit + 1)).fetchall()
    alerts = [{"id": row[0], **json.loads(row[1])} for row in rows[:limit]]
    return {"alerts": alerts, "next_after_id": alerts[-1]["id"] if alerts else after_id,
            "has_more": len(rows) > limit}
