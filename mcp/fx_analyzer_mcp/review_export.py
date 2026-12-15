"""Write a self-contained weekly review using the frozen analysis observation."""
import json
import math
import re
from datetime import date, datetime, timedelta, timezone

from .bridge import atomic_write
from .storage import utc_timestamp

JST = timezone(timedelta(hours=9))
LIMITS = {"M5": 1500, "M15": 500, "H1": 200, "H4": 200, "D1": 200, "W1": 200}
REF_KEYS = ("source_id", "chart_id", "symbol", "event_id", "captured_at")
DATA_TAG = '<script type="application/json" id="weekly-data">'
PLACEHOLDER = DATA_TAG + "__FX_WEEKLY_DATA__</script>"
WEEKLY_NAME = re.compile(r"FX-Review-\d{4}-\d{4}-\d{4}\.HTML")


def week_dates(day: date):
    monday = day - timedelta(days=day.weekday())
    return monday, monday + timedelta(days=4)


def week_filename(monday, friday):
    return f"FX-Review-{monday:%Y-%m%d}-{friday:%m%d}.HTML"


SHORT_FRAMES = ("M15", "M5")
BODY_BREAK_TITLES = ("順張り(追従)", "順張り(ブレイク)")
FORECAST_LABEL = re.compile(r"(?<![a-z0-9])s[0-9]*(?![a-z0-9])|予測|シナリオ", re.IGNORECASE)


def forecast_lines(drawings):
    return [
        obj for obj in (drawings or {}).get("objects", [])
        if obj.get("kind") == "trend_line"
        and FORECAST_LABEL.search(f"{obj.get('name', '')} {obj.get('description', '')}")
    ]


def is_body_break(bar, level, side):
    opened, closed = bar.get("open"), bar.get("close")
    if type(opened) not in (int, float) or type(closed) not in (int, float):
        return False
    return opened <= level < closed if side == "buy" else closed < level <= opened


def valid_trade(value):
    if not isinstance(value, dict) or value.get("mode") not in ("regular", "scalp"):
        return None
    side = value.get("side")
    entry, stop, target = (value.get(key) for key in ("entry", "stop", "target"))
    if side not in ("buy", "sell") or not all(
        type(price) in (int, float) and 0 < price <= 1e18 for price in (entry, stop, target)
    ):
        return None
    direction = 1 if side == "buy" else -1
    risk = (entry - stop) * direction
    reward = (target - entry) * direction
    if risk <= 0 or reward <= 0 or not math.isclose(reward, 2 * risk, rel_tol=1e-6):
        return None
    return dict(side=side, entry=entry, stop=stop, target=target, mode=value["mode"])


def review_parts(result, bars, *, day, previous, entry_window=None):
    comments, annotations = {}, {}
    incoming = result.get("review") or {}
    if not isinstance(incoming, dict):
        return comments, annotations
    daily = previous.get("daily_comments", {}).get(str(day), {})
    saved = previous.get("annotations", {})
    h1 = incoming.get("H1")
    candidate = isinstance(h1, dict) and h1.get("decision") == "candidate"
    for frame in LIMITS:
        block = incoming.get(frame)
        if not isinstance(block, dict):
            continue
        if frame == "W1" and (day.weekday() != 0 or "W1" in daily):
            continue
        if frame in ("D1", "H4", "H1") and block.get("decision") == "unchanged":
            continue
        update_comment = frame != "H4" or "H4" not in daily or block.get("decision") == "update"
        title, summary = block.get("title"), block.get("summary")
        if update_comment and isinstance(title, str) and title.strip() and isinstance(summary, str) and summary.strip():
            comments[frame] = [title[:200], summary[:4000]]
        frame_bars = bars.get(frame, [])
        times = {utc_timestamp(bar["open_time"]): bar["open_time"] for bar in frame_bars}
        by_open_time = {bar["open_time"]: bar for bar in frame_bars}
        closed_times = {bar["open_time"] for bar in bars.get(frame, []) if bar.get("is_closed") is True}
        if entry_window and frame in SHORT_FRAMES:
            start = datetime.fromisoformat(entry_window["window_start"])
            end = datetime.fromisoformat(entry_window["window_end"])
            duration = timedelta(minutes=int(frame[1:]))
            closed_times = {
                at for at in closed_times
                if start < datetime.fromisoformat(utc_timestamp(at)) + duration <= end
            }
        points = block.get("points")
        if not isinstance(points, list):
            continue
        cap = {"W1": max(0, 1 - len(saved.get("W1", []))),
               "D1": max(0, 5 - len(saved.get("D1", [])))}.get(frame)
        for point in points:
            if cap is not None and len(annotations.get(frame, [])) >= cap:
                break
            if not isinstance(point, dict):
                continue
            price, title, note = (point.get(key) for key in ("price", "title", "text"))
            if type(price) not in (int, float) or not 0 < price <= 1e18 or not math.isfinite(price):
                continue
            if not all(isinstance(value, str) and value.strip() for value in (title, note)):
                continue
            try:
                at = times.get(utc_timestamp(point.get("time")))
            except (TypeError, ValueError, AttributeError, OverflowError):
                continue
            if at:
                if frame in ("H4", "H1"):
                    if at not in closed_times:
                        continue
                    prior_points = [*saved.get(frame, []), *annotations.get(frame, [])]
                    if any(p["time"] == at and p["price"] == price and p["title"] == title[:200]
                           for p in prior_points if "analysis_slot" not in p):
                        continue
                item = dict(time=at, price=price, title=title[:200], text=note[:2000])
                if frame == "H4":
                    item["entry_candidate"] = True
                trade = valid_trade(point.get("trade"))
                if entry_window and frame in SHORT_FRAMES and at not in closed_times:
                    continue
                historical = block.get("decision") == "candidate" and at in closed_times
                if frame in SHORT_FRAMES and (not trade or (not candidate and trade["mode"] != "scalp" and not historical)):
                    continue
                if trade:
                    item["trade"] = trade
                setup_id = point.get("setup_id")
                if frame in SHORT_FRAMES and isinstance(setup_id, str) and setup_id.strip():
                    item["setup_id"] = setup_id.strip()[:100]
                if entry_window and frame in SHORT_FRAMES and title.startswith(BODY_BREAK_TITLES):
                    if not historical or not is_body_break(by_open_time[at], price, trade["side"]):
                        continue
                    item["body_break"] = True
                annotations.setdefault(frame, []).append(item)
    for frame, other in (("M15", "M5"), ("M5", "M15")):
        counterparts = annotations.get(other, [])
        annotations[frame] = [point for point in annotations.get(frame, [])
                              if point.get("setup_id") and (point.get("body_break") or any(
                                  p.get("setup_id") == point["setup_id"] and p["trade"] == point["trade"]
                                  for p in counterparts))]
        if not annotations[frame]:
            comments.pop(frame, None)
    return comments, annotations


def renumber_legacy(annotations):
    short = sorted(
        (point for frame in SHORT_FRAMES for point in annotations.get(frame, [])),
        key=lambda point: point["number"],
    )
    for number, point in enumerate(short, 1):
        point["number"] = number
    for frame in LIMITS.keys() - set(SHORT_FRAMES):
        for number, point in enumerate(annotations.get(frame, []), 1):
            point["number"] = number


def merge_annotations(annotations, additions):
    def identity(point):
        return (point["time"], point["price"], point["title"], point["text"],
                point.get("trade"), point.get("analysis_slot"))

    number = max((p["number"] for frame in SHORT_FRAMES for p in annotations.get(frame, [])), default=0)
    groups = {}
    for frame in SHORT_FRAMES:
        for point in additions.get(frame, []):
            setup = point.get("setup_id")
            if setup:
                groups.setdefault(setup, []).append((frame, point))
            elif frame == "M15":
                groups[object()] = [(frame, point)]
    for group in groups.values():
        if not any(frame == "M15" or point.get("body_break") for frame, point in group):
            continue
        old_numbers = {
            old["number"] for frame, point in group for old in annotations.get(frame, [])
            if identity(old) == identity(point)
        }
        if len(old_numbers) == 1:
            shared_number = next(iter(old_numbers))
        else:
            number += 1
            shared_number = number
        for frame, point in group:
            existing = annotations.setdefault(frame, [])
            if not any(old["number"] == shared_number and identity(old) == identity(point) for old in existing):
                existing.append(dict(point, number=shared_number))

    for frame in LIMITS.keys() - set(SHORT_FRAMES):
        points = additions.get(frame, [])
        if not points:
            continue
        existing = annotations.setdefault(frame, [])
        number = max((point["number"] for point in existing), default=0)
        seen = {identity(point) for point in existing}
        for point in points:
            key = identity(point)
            if key not in seen:
                number += 1
                existing.append(dict(point, number=number))
                seen.add(key)


SCENARIO_FRAMES = ("W1", "D1", "H4", "H1")


def scenario_paths(result, snapshot, comments, previous):
    paths = dict(previous.get("scenario_paths", {}))
    for frame in SCENARIO_FRAMES:
        block = (result.get("review") or {}).get(frame)
        if not isinstance(block, dict) or "scenario" not in block or frame not in comments:
            continue
        scenario = block["scenario"]
        if scenario is None:
            paths.pop(frame, None)
            continue
        if not isinstance(scenario, dict):
            continue
        prices, condition = scenario.get("prices"), scenario.get("condition")
        bars = snapshot["bars"].get(frame, [])
        if not bars or not isinstance(prices, list) or not 1 <= len(prices) <= 4 or not all(
            type(price) in (int, float) and 0 < price <= 1e18 for price in prices
        ) or not isinstance(condition, str) or not condition.strip():
            continue
        newest = max(bars, key=lambda bar: utc_timestamp(bar["open_time"]))
        paths[frame] = dict(anchor=newest["close"], prices=prices, condition=condition[:1000],
                            captured_at=snapshot["captured_at"])
    return paths


HISTORY_FRAMES = ("D1", "H4", "H1")


def record_forecast_history(history, result, snapshot, slot):
    paths = scenario_paths(result, snapshot, dict.fromkeys(HISTORY_FRAMES), {})
    lines = forecast_lines(snapshot.get("main_pc_drawings"))
    for frame in HISTORY_FRAMES:
        path = paths.get(frame)
        entry = {"time": snapshot["captured_at"]}
        if path:
            entry["scenario"] = path
        if frame == "H1" and lines:
            entry["lines"] = lines
        if len(entry) > 1:
            history.setdefault(frame, {})[slot] = entry


def render_review_page(template, data):
    if template.count(PLACEHOLDER) != 1:
        raise ValueError("invalid weekly review template")
    payload = json.dumps(data, ensure_ascii=False, separators=(",", ":"), allow_nan=False)
    payload = payload.replace("<", "\\u003c")
    return template.replace(PLACEHOLDER, DATA_TAG + payload + "</script>", 1)


def export_review(bridge, folder, job, result):
    day = datetime.fromisoformat(job["slot"]).astimezone(JST).date()
    monday, friday = week_dates(day)
    page = folder / week_filename(monday, friday)
    try:
        saved = page.read_text(encoding="utf-8-sig")
    except FileNotFoundError:
        data = dict(monday=str(monday), friday=str(friday), charts=[], jobs=[])
    else:
        _, tag, payload = saved.partition(DATA_TAG)
        if not tag:
            raise ValueError("weekly review data missing")
        data = json.loads(payload.split("</script>", 1)[0])
        if data["monday"] != str(monday) or data["friday"] != str(friday):
            raise ValueError("weekly review date mismatch")
    if job["id"] in data["jobs"]:
        return

    ctx = json.loads(job["input"])
    ref = {key: ctx[key] for key in REF_KEYS}
    scope = tuple(ref[key] for key in REF_KEYS[:3])
    snapshot = bridge.store.review_context(*scope, event_pk=ctx["event_pk"])
    if snapshot.get("status") != "ok" or any(snapshot[key] != ref[key] for key in REF_KEYS):
        raise ValueError("analysis snapshot unavailable")
    snapshot.pop("fingerprint", None)
    snapshot["bars"] = {tf: snapshot["bars"][tf][:limit] for tf, limit in LIMITS.items() if tf in snapshot["bars"]}
    if not any(snapshot["bars"].values()):
        return
    snapshot["freshness"] = "ready"
    for key in ("main_pc_drawings", "chart_legend"):
        if key in ctx:
            snapshot[key] = ctx[key]
    charts = data["charts"]
    index = next((i for i, item in enumerate(charts) if tuple(item[key] for key in REF_KEYS[:3]) == scope), len(charts))
    previous = charts[index] if index < len(charts) else {}
    comments, additions = review_parts(
        result, snapshot["bars"], day=day, previous=previous, entry_window=ctx.get("entry_review_window")
    )
    daily = previous.get("daily_comments", {})
    daily.setdefault(str(day), {}).update(comments)
    paths = scenario_paths(result, snapshot, comments, previous)
    history = previous.get("forecast_history", {})
    record_forecast_history(history, result, snapshot, job["slot"])
    annotations = previous.get("annotations", {})
    if previous.get("annotation_numbering") != 2:
        renumber_legacy(annotations)
    merge_annotations(annotations, additions)
    snapshot.update(daily_comments=daily, annotations=annotations, annotation_numbering=2,
                    scenario_paths=paths, forecast_history=history)
    charts[index:index + 1] = [snapshot]
    data["jobs"].append(job["id"])

    template = (folder / "FX-Review.HTML").read_text(encoding="utf-8-sig")
    atomic_write(page, render_review_page(template, data).encode("utf-8"))


def embed_chart_feedback(folder, documents, published):
    batches = {}
    text_fields = {"source_id": 100, "chart_id": 100, "symbol": 80, "note": 4000}
    for owner, document in documents:
        try:
            monday = date.fromisoformat(document.get("week"))
        except (TypeError, ValueError):
            continue
        if monday.weekday() != 0:
            continue
        points = []
        for point in document["points"][:500]:
            if not isinstance(point, dict) or not all(
                isinstance(point.get(key), str) and 0 < len(point[key]) <= limit
                for key, limit in text_fields.items()
            ):
                continue
            if point.get("frame") not in LIMITS:
                continue
            number, time, price = (point.get(key) for key in ("number", "time", "price"))
            if not (type(number) is int and 0 < number <= 1_000_000
                    and type(time) is int and 0 < time < 4_000_000_000_000
                    and type(price) in (int, float) and 0 < price < 1e18):
                continue
            item = {key: point[key] for key in (*text_fields, "number", "frame", "time", "price")}
            if type(point.get("analysis_point_number")) is int and point["analysis_point_number"] > 0:
                item["analysis_point_number"] = point["analysis_point_number"]
            points.append(item)
        batches.setdefault(monday, {})[owner] = points
    for monday, feedback in batches.items():
        if published.get(monday) == feedback:
            continue
        page = folder / week_filename(*week_dates(monday))
        if not page.is_file():
            continue
        saved = page.read_text(encoding="utf-8-sig")
        prefix, tag, tail = saved.partition(DATA_TAG)
        payload, end, suffix = tail.partition("</script>")
        if not tag or not end:
            raise ValueError("weekly review data missing")
        data = json.loads(payload)
        if data.get("monday") != monday.isoformat():
            raise ValueError("weekly review date mismatch")
        embedded = data.setdefault("user_feedback", {})
        if any(embedded.get(owner) != points for owner, points in feedback.items()):
            embedded.update(feedback)
            updated = json.dumps(data, ensure_ascii=False, separators=(",", ":"), allow_nan=False)
            updated = updated.replace("<", "\\u003c")
            atomic_write(page, (prefix + tag + updated + end + suffix).encode("utf-8"))
        published[monday] = feedback
