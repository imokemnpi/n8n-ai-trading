"""Validate and merge structured Codex annotations for one weekly chart."""
from datetime import datetime, timedelta
from math import isfinite

from fx_analyzer_mcp.deltas import utc_timestamp

SHORT = {"M5", "M15"}
SUMMARY = {"W1", "D1", "H4", "H1"}
LINE_FRAMES = {"D1", "H4", "H1"}
COLORS = {"buy": 0x5869FF, "sell": 0xFF9D63}
ASSESSMENTS = {"high": "妥当性：高い", "low": "妥当性：低い"}


def coordinate(item):
    if not isinstance(item, dict):
        return None
    price = item.get("price")
    if type(price) not in (int, float) or not isfinite(price) or not 0 < price <= 1e18:
        return None
    try:
        return {"time": utc_timestamp(item["time"]), "price": price}
    except (ValueError, TypeError, KeyError, AttributeError, OverflowError):
        return None


def merge_review_layers(chart, review, bars, day, slot):
    slot_time = datetime.fromisoformat(slot)
    times = {
        frame: {utc_timestamp(row["open_time"]) for row in rows if row.get("is_closed") is True}
        for frame, rows in bars.items()
    }
    annotations = chart.setdefault("annotations", {})
    daily = chart.setdefault("daily_comments", {})
    comments = daily.setdefault(str(day), {})
    lines = []

    def add_point(frame, position, title, note, **extra):
        entries = annotations.setdefault(frame, [])
        point = dict(position, title=title, text=note, analysis_slot=slot, **extra)
        key = tuple(point.get(k) for k in ("time", "price", "side", "summary_point"))
        if any(tuple(existing.get(k) for k in ("time", "price", "side", "summary_point")) == key for existing in entries):
            return
        point["number"] = max((p["number"] for p in entries if type(p.get("number")) is int), default=0) + 1
        entries.append(point)

    for item in review.get("points", []):
        frame, side = item["frame"], item["side"]
        position = coordinate(item)
        if frame not in SHORT or side not in COLORS or not position or position["time"] not in times.get(frame, set()):
            continue
        close = datetime.fromisoformat(position["time"]) + timedelta(minutes=int(frame[1:]))
        if not slot_time - timedelta(hours=6) < close <= slot_time:
            continue
        rating = ASSESSMENTS[item["assessment"]]
        add_point(frame, position, ("買い" if side == "buy" else "売り") + " · " + rating,
                  item["reason"][:2000], side=side)

    for item in review.get("comments", []):
        frame = item["frame"]
        title, note = item["title"].strip(), item["text"].strip()
        if frame not in SUMMARY or not title or not note:
            continue
        if frame == "W1":
            # The weekly view is read from Monday's slot; fill it once per week, even if Monday's runs failed.
            monday = str(day - timedelta(days=day.weekday()))
            daily.setdefault(monday, {}).setdefault("W1", [title[:200], note[:4000]])
            continue
        comments[frame] = [title[:200], note[:4000]]
        if frame in {"H4", "H1"}:
            point = coordinate(item["point"])
            if point and point["time"] in times.get(frame, set()):
                add_point(frame, point, title[:200], note[:2000], summary_point=True)

    for item in review.get("lines", []):
        frame, side = item["frame"], item["side"]
        start, end = coordinate(item["start"]), coordinate(item["end"])
        if frame not in LINE_FRAMES or side not in COLORS or not start or not end or start["time"] >= end["time"]:
            continue
        name = ("買い" if side == "buy" else "売り") + "予測線 · " + frame
        lines.append(dict(kind="trend_line", frame=frame, side=side, anchors=[start, end],
                          name=name, description=ASSESSMENTS[item["assessment"]] + " · " + item["reason"][:2000],
                          color=COLORS[side], width=2, style=1 if item["assessment"] == "low" else 0))
    chart["n8n_forecast_lines"] = lines
    record_line_history(chart, lines, slot)


def record_line_history(chart, lines, slot):
    """Keep each slot's forecast lines so the page's past-forecast buttons can show them later."""
    history = chart.setdefault("forecast_history", {})
    for frame in LINE_FRAMES:
        frame_lines = [line for line in lines if line["frame"] == frame]
        if frame_lines:
            start = min(line["anchors"][0]["time"] for line in frame_lines)
            history.setdefault(frame, {})[slot] = {"time": start, "lines": frame_lines}