"""Keep forecast evidence and role-specific feedback for the six-hour workflow."""
from contextlib import closing
from datetime import datetime, timedelta, timezone
import hashlib
import json
import math
import sqlite3

FRAMES = {"D1", "H4", "H1"}
SIDES = {"buy", "sell"}
BAR = timedelta(minutes=5)
STATUS = {"fulfilled", "invalidated", "not_triggered", "inconclusive"}


def as_time(value):
    try:
        parsed = datetime.fromisoformat(value)
    except (ValueError, TypeError):
        return None
    return parsed.astimezone(timezone.utc) if parsed.tzinfo else None


def valid_price(value):
    return type(value) in (int, float) and math.isfinite(value) and 0 < value <= 1e18


def connection(path):
    db = sqlite3.connect(path, timeout=10)
    db.row_factory = sqlite3.Row
    db.execute("""CREATE TABLE IF NOT EXISTS forecasts(
      id TEXT PRIMARY KEY, slot TEXT NOT NULL, symbol TEXT NOT NULL, side TEXT NOT NULL,
      issued TEXT NOT NULL, deadline TEXT NOT NULL, line TEXT NOT NULL,
      outcome TEXT, feedback TEXT, reviewed TEXT)""")
    return db


def observations(chart, issued, deadline):
    # Only complete candles entirely after issuance and inside the forecast period.
    observed = []
    for candle in chart.get("bars", {}).get("M5", []):
        opened = as_time(candle.get("open_time"))
        if (opened is not None and issued <= opened and opened + BAR <= deadline
                and candle.get("is_closed") is True
                and valid_price(candle.get("high")) and valid_price(candle.get("low"))):
            observed.append((opened, candle["low"], candle["high"]))
    return sorted(observed)


def prepare(path, request):
    context = request.get("marketContext")
    if not isinstance(context, dict) or not isinstance(context.get("charts"), list):
        return {}
    cutoff = as_time(context.get("read_at"))
    if cutoff is None:
        return {}
    chart_map = {chart["symbol"]: chart for chart in context["charts"]}
    past = {"buy": [], "sell": []}
    due = []
    with closing(connection(path)) as db:
        for row in db.execute("""SELECT * FROM forecasts WHERE outcome IS NOT NULL
                                  AND reviewed < ? ORDER BY reviewed DESC, id LIMIT 256""", (cutoff.isoformat(),)):
            if row["symbol"] in chart_map and len(past[row["side"]]) < 8:
                past[row["side"]].append({
                    "symbol": row["symbol"], "side": row["side"], "frame": json.loads(row["line"])["frame"],
                    "forecast_at": row["issued"], "outcome": row["outcome"], "feedback": row["feedback"],
                })
        for row in db.execute("""SELECT * FROM forecasts WHERE outcome IS NULL AND deadline <= ?
                                  ORDER BY deadline, id LIMIT 48""", (cutoff.isoformat(),)):
            chart = chart_map.get(row["symbol"])
            if chart is None:
                continue
            line = json.loads(row["line"])
            issued, deadline = as_time(row["issued"]), as_time(row["deadline"])
            candles = observations(chart, issued, deadline)
            anchor = line["end"]["price"]
            hits = [opened for opened, low, high in candles if low <= anchor <= high]
            continuous = bool(candles and candles[0][0] < issued + BAR
                              and candles[-1][0] + 2 * BAR > deadline
                              and all(right[0] - left[0] == BAR for left, right in zip(candles, candles[1:])))
            due.append({
                "id": row["id"], "symbol": row["symbol"], "issued_at": row["issued"], "deadline": row["deadline"],
                **line, "confirmed_bars": len(candles), "complete_coverage": continuous,
                "target_first_touched_at": hits[0].isoformat() if hits else None,
            })
    return {"past": past, "due": due}


def save(path, request, verdict):
    context = request["marketContext"]
    cutoff = as_time(context.get("read_at"))
    if cutoff is None:
        return
    now = datetime.now(timezone.utc)
    if cutoff > now:
        return
    issued = now
    slot = request["slot"]
    eligible = {chart["symbol"] for chart in context["charts"] if chart.get("freshness") == "ready"}
    with closing(connection(path)) as db, db:
        allowed = {entry["id"]: entry for entry in prepare(path, request).get("due", [])}
        for item in verdict.get("forecastFeedback", []):
            evidence = allowed.get(item["id"])
            outcome, note = item["outcome"], item["feedback"].strip()[:1200]
            if evidence is None or outcome not in STATUS or not note:
                continue
            if (not evidence["complete_coverage"] or not evidence.get("trigger", "").strip()
                    or (outcome == "fulfilled" and not evidence["target_first_touched_at"])
                    or (outcome == "invalidated" and not evidence.get("invalidation", "").strip())):
                # Preserve the uncertainty rather than turning partial candles into an experience rule.
                outcome = "inconclusive"
                note = "条件の記録または確定足の証拠が不足し、結果を確定できなかった。"
            db.execute("""UPDATE forecasts SET outcome=?, feedback=?, reviewed=?
                          WHERE id=? AND outcome IS NULL""", (outcome, note, now.isoformat(), item["id"]))

        rows = []
        for review in verdict.get("htmlReview", []):
            symbol = review["symbol"]
            if symbol not in eligible:
                continue
            for line in review["lines"]:
                side, frame = line["side"], line["frame"]
                start, end = as_time(line["start"]["time"]), as_time(line["end"]["time"])
                if (side not in SIDES or frame not in FRAMES or start is None or end is None
                        or not start < end or not issued < end <= issued + timedelta(days=7)
                        or not all(valid_price(line[key]["price"]) for key in ("start", "end"))):
                    continue
                encoded = json.dumps(line, ensure_ascii=False, sort_keys=True)
                identity = json.dumps([slot, symbol, side, frame, line["start"], line["end"]], sort_keys=True)
                forecast_id = hashlib.sha256(identity.encode()).hexdigest()[:24]
                rows.append((forecast_id, slot, symbol, side, issued.isoformat(), end.isoformat(), encoded))
        db.executemany("""INSERT OR IGNORE INTO forecasts(id,slot,symbol,side,issued,deadline,line)
                          VALUES(?,?,?,?,?,?,?)""", rows)