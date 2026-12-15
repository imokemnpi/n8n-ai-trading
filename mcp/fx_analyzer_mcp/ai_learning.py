"""Persist AI observations and build evidence for the Saturday review."""
import hashlib
import json
from datetime import datetime, timedelta

from .deltas import canonical, now_utc
from .review_export import DATA_TAG, JST, week_dates, week_filename
from .bridge import atomic_write
from .storage import utc_timestamp

CATEGORIES = ("forecast", "entry", "general")


def add_learning(conn, category, rule, evidence, origin):
    if category not in CATEGORIES or not isinstance(rule, str) or not isinstance(evidence, str):
        raise ValueError("invalid AI learning")
    rule, evidence = rule.strip(), evidence.strip()
    if not 1 <= len(rule) <= 1500 or not 1 <= len(evidence) <= 2500:
        raise ValueError("AI learning requires a rule and supporting evidence")
    key = hashlib.sha256(canonical([category, rule, evidence]).encode()).hexdigest()[:24]
    conn.execute("INSERT OR IGNORE INTO ai_learning VALUES(?,?,?,?,?,?)",
                 (key, category, rule, evidence, origin, now_utc()))
    return key


def learning_context(store):
    with store.connection() as conn:
        result = []
        for category in CATEGORIES:
            result.extend(dict(row) for row in conn.execute(
                "SELECT id, category, rule, evidence, origin, created_at FROM ai_learning "
                "WHERE category=? ORDER BY created_at DESC, id DESC LIMIT 8", (category,)
            ))
    return result


def page_for_slot(folder, slot):
    monday, friday = week_dates(datetime.fromisoformat(slot).astimezone(JST).date())
    return folder / week_filename(monday, friday)


def read_review(page):
    html = page.read_text(encoding="utf-8-sig")
    prefix, tag, tail = html.partition(DATA_TAG)
    payload, end, suffix = tail.partition("</script>")
    if not tag or not end:
        raise ValueError("weekly review data missing")
    return prefix, json.loads(payload), end + suffix


def weekly_evidence(bridge, page, slot):
    _, report, _ = read_review(page)
    start = datetime.fromisoformat(report["monday"] + "T00:00:00+09:00")
    cutoff = datetime.fromisoformat(slot)
    output, anchors = [], {}
    for chart in report["charts"]:
        scope = tuple(chart[k] for k in ("source_id", "chart_id", "symbol"))
        latest = bridge.store.context(*scope, limit=1, as_of=slot)
        bars = chart["bars"]
        if latest.get("status") == "ok":
            full = bridge.store.review_context(*scope, event_pk=latest["event_pk"])
            if full.get("status") == "ok":
                bars = full["bars"]
        observed = {}
        for frame, minutes in (("M5", 5), ("H1", 60), ("H4", 240), ("D1", 1440)):
            observed[frame] = sorted(
                (datetime.fromisoformat(bar["open_time"]), bar) for bar in bars.get(frame, [])
                if bar.get("is_closed") is True
                and start <= datetime.fromisoformat(bar["open_time"])
                and datetime.fromisoformat(bar["open_time"]) + timedelta(minutes=minutes) <= cutoff
            )
        review_points, entries = [], []
        for frame, points in chart.get("annotations", {}).items():
            for point in points:
                at = datetime.fromisoformat(point["time"])
                if not start <= at < cutoff:
                    continue
                key = f"{len(output)}:{frame}:{point['number']}:{point['time']}"
                anchors[key] = dict(zip(("source_id", "chart_id", "symbol"), scope),
                                    frame=frame, time=int(at.timestamp()*1000), price=point["price"],
                                    analysis_point_number=point["number"])
                item = {**point, "point_id": key, "frame": frame}
                if frame not in ("M15", "M5") or not point.get("trade"):
                    review_points.append(item)
                    continue
                duration = timedelta(minutes=int(frame[1:]))
                after = [(ts, bar) for ts, bar in observed["M5"]
                         if at + duration <= ts < at + duration + timedelta(hours=6)]
                trade = point["trade"]
                buy = trade["side"] == "buy"
                entry_at = next((ts for ts, bar in after if bar["low"] <= trade["entry"] <= bar["high"]), None)
                touches = []
                for ts, bar in after:
                    if entry_at is None or ts < entry_at:
                        continue
                    stop = bar["low"] <= trade["stop"] if buy else bar["high"] >= trade["stop"]
                    target = bar["high"] >= trade["target"] if buy else bar["low"] <= trade["target"]
                    if stop or target:
                        touches.append({"time": ts.isoformat(), "stop_level_touched": stop,
                                        "target_level_touched": target})
                        break
                entries.append(dict(
                    **item, observed_bars=len(after),
                    entry_level_in_range_at=entry_at.isoformat() if entry_at else None,
                    first_level_touch=touches[0] if touches else None,
                    observed_low=min((bar["low"] for _, bar in after), default=None),
                    observed_high=max((bar["high"] for _, bar in after), default=None),
                ))
        output.append({
            "symbol": scope[2], "forecast_history": chart.get("forecast_history", {}),
            "weekly_forecast": chart.get("scenario_paths", {}).get("W1"),
            "actual_ohlc_columns": ["time", "open", "high", "low", "close"],
            "actual_ohlc": {
                frame: [[ts.isoformat(), *(bar[k] for k in ("open", "high", "low", "close"))]
                        for ts, bar in observed[frame]]
                for frame in ("D1", "H4", "H1")
            },
            "review_points": review_points, "entry_candidates": entries,
        })
    return {"week": report["monday"], "cutoff": slot, "charts": output}, anchors


def publish_questions(page, slot, questions):
    if not questions:
        return
    prefix, report, suffix = read_review(page)
    saved = report.setdefault("ai_questions", {})
    if slot in saved:
        return
    existing = [point["number"] for points in saved.values() for point in points]
    existing.extend(point["number"] for points in report.get("user_feedback", {}).values()
                    for point in points)
    start = max(existing, default=0) + 1
    saved[slot] = [dict(point, number=number) for number, point in enumerate(questions, start)]
    payload = canonical(report).replace("<", "\u003c")
    atomic_write(page, (prefix + DATA_TAG + payload + suffix).encode("utf-8"))
