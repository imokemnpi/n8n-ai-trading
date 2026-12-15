"""Render weekly n8n analysis snapshots with the standard FX review template."""
import json
import re
from datetime import datetime
from html import escape
from workflow_review_layers import merge_review_layers

from fx_analyzer_mcp.bridge import atomic_write
from fx_analyzer_mcp.review_export import DATA_TAG, JST, LIMITS, render_review_page, week_dates, week_filename

SLOT = re.compile(r"\d{4}-\d{2}-\d{2}T\d{2}:00:00\.000Z")
TITLE = re.compile(r"^# FX Analyzer 6時間レビュー\n\n([^\n]+)\n\n## 判定\n\n([^\n]+)\n\n")


def export_workflow_review(folder, template_path, payload):
    if not isinstance(payload, dict):
        raise ValueError("Expected a review object")
    saved = payload.get("saved")
    context = payload.get("marketContext")
    if not isinstance(saved, dict) or not isinstance(context, dict):
        raise ValueError("Missing saved review or chart context")
    name = saved.get("path")
    slot = payload.get("slot")
    if not isinstance(slot, str) or not SLOT.fullmatch(slot):
        raise ValueError("Invalid review slot")
    stem = "fx-decision-6h-" + slot[:13].replace("T", "-") + "Z"
    markdown_path = folder / (stem + ".md")
    if name != str(markdown_path) or saved.get("status") not in ("saved", "already_saved"):
        raise ValueError("The Markdown save result does not match the review slot")
    markdown = markdown_path.read_text(encoding="utf-8")
    header = TITLE.match(markdown)
    if not header or header[1] != slot:
        raise ValueError("The saved Markdown is not a matching six-hour review")
    verdict = header[2]
    day = datetime.fromisoformat(slot).astimezone(JST).date()
    monday, friday = week_dates(day)
    charts = []
    review_layers = {entry["symbol"]: entry for entry in payload.get("htmlReview", [])}
    for chart in context.get("charts", []):
        bars = {frame: chart.get("bars", {}).get(frame) for frame in LIMITS}
        bars = {frame: candles for frame, candles in bars.items()
                if isinstance(candles, list) and candles}
        if not bars:
            continue
        charts.append({
            "source_id": chart["source_id"], "chart_id": chart["chart_id"], "symbol": chart["symbol"],
            "captured_at": chart.get("captured_at"), "bars": bars,
            **({"main_pc_drawings": chart["main_pc_drawings"]} if chart.get("main_pc_drawings") else {}),
            "observation_status": {"last_tick_at": chart.get("last_tick_at")},
            "freshness": "ready" if chart.get("freshness") == "ready" else "stale",
        })
    if not charts:
        raise ValueError("No supported chart observations to render")
    page = folder / week_filename(monday, friday)
    data = {"monday": str(monday), "friday": str(friday), "charts": [], "jobs": []}
    if page.is_file():
        _, tag, embedded = page.read_text(encoding="utf-8-sig").partition(DATA_TAG)
        encoded, closing, _ = embedded.partition("</script>")
        if not tag or not closing:
            raise ValueError("Missing weekly review data")
        data = json.loads(encoded)
        if (data.get("monday"), data.get("friday")) != (str(monday), str(friday)):
            raise ValueError("Weekly review date mismatch")

    result = {"status": "saved", "path": str(page), "filename": page.name}
    reviews = data.setdefault("n8n_reviews", {})
    if slot in reviews:
        return {**result, "status": "already_saved"}

    identity = ("source_id", "chart_id", "symbol")
    by_identity = {tuple(chart[key] for key in identity): chart for chart in data["charts"]}
    for chart in charts:
        key = tuple(chart[field] for field in identity)
        previous = by_identity.get(key, {})
        incoming = chart.pop("bars")
        bars = previous.setdefault("bars", {})
        for frame, candles in incoming.items():
            indexed = {candle_time(row): row for row in bars.get(frame, [])}
            indexed.update({candle_time(row): row for row in candles})
            bars[frame] = [indexed[stamp] for stamp in sorted(indexed, reverse=True)[:LIMITS[frame]]]
        if not previous.get("captured_at") or str(chart.get("captured_at") or "") >= str(previous["captured_at"]):
            chart["observation_status"] = {**previous.get("observation_status", {}), **chart["observation_status"]}
            previous.update(chart)
        if chart["symbol"] in review_layers:
            merge_review_layers(previous, review_layers[chart["symbol"]], incoming, day, slot)
        by_identity[key] = previous

    data["charts"] = list(by_identity.values())
    data["jobs"].append("n8n:" + slot)
    reviews[slot] = {"verdict": verdict, "markdown": markdown}
    atomic_write(page, render_workflow_page(template_path, data).encode("utf-8"))
    return result


SHOWN_REVIEWS = 1


def render_workflow_page(template_path, data):
    """Template page plus the latest few six-hour reviews; older ones stay in the data and the Markdown files."""
    page_text = render_review_page(template_path.read_text(encoding="utf-8-sig"), data)
    anchor = "<main>"
    if page_text.count(anchor) != 1:
        raise ValueError("Review template needs one <main> element")
    reviews = sorted(data.get("n8n_reviews", {}).items(), reverse=True)
    entries = []
    for review_slot, review in reviews[:SHOWN_REVIEWS]:
        label = datetime.fromisoformat(review_slot).astimezone(JST).strftime("%m/%d %H:%M JST")
        entries.append(
            f'<details><summary>{escape(label)} · {escape(review["verdict"])}</summary>'
            f'<pre style="white-space:pre-wrap;overflow-wrap:anywhere">{escape(review["markdown"])}</pre>'
            '</details>'
        )
    older = len(reviews) - SHOWN_REVIEWS
    note = (f'<p class="meta">ほかに今週 {older} 件。各回の全文は fx-decision-6h-*.md に保存されています。</p>'
            if older > 0 else '')
    summary = (
        '<section class="panel" aria-labelledby="six-hour-summary" style="padding:16px;margin-bottom:16px">'
        '<h2 id="six-hour-summary">直近の6時間レビュー</h2>' + ''.join(entries) + note + '</section>'
    )
    return page_text.replace(anchor, anchor + summary, 1)


def candle_time(row):
    if isinstance(row, list):
        return int(row[0])
    return int(datetime.fromisoformat(row["open_time"]).timestamp() * 1000)
