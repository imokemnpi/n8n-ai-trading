"""Keep six-hour analysis state inside fx-analyzer so n8n only passes a run id between steps.

Each step reads the stored snapshot, calls the Codex runner or a local helper, stores the result
and returns a small summary. Steps that already finished return their stored result, so n8n can
retry a failed step without running Codex again for the steps before it.
"""
import http.client
import json
import os
import re
import secrets
import sqlite3
import time
from datetime import datetime, timezone
from pathlib import Path
from threading import Lock, Thread

from fx_analyzer_mcp.bridge import atomic_write, load_config
from market_data import latest_market_data
from workflow_forecast import publish_directions
from workflow_memory import prepare as prepare_memory, save as save_memory
from workflow_review import export_workflow_review
import workflow_experience as experience

RUN_ID = re.compile(r"run-\d{8}T\d{6}Z-[0-9a-f]{8}")
# "codexdirections" is Codex's own six-hour forecast. The directions step runs it alongside Claude's.
STEPS = ("directions", "codexdirections", "candidates", "judge", "decision", "html")
FORECAST_FILES = {"claude": "forecast.tsv", "codex": "forecast-codex.tsv"}
DIRECTION_FRAMES = ("W1", "D1", "H4", "H1")
# MT4 colours (BGR integers) the user draws per timeframe: RoyalBlue H1, SlateBlue H4, Maroon D1, Teal W1.
LINE_COLOR_FRAMES = {14772545: "H1", 13458026: "H4", 128: "D1", 8421376: "W1"}
KEEP_SECONDS = 14 * 24 * 3600
RUNNER = ("127.0.0.1", 8081)
REVIEW_LOCK = Lock()
REVIEW_TEMPLATE = Path("/app/templates/FX-Review.HTML")
_LOCKS = {}
_LOCKS_GUARD = Lock()
_STORE_LOCK = Lock()


class RunError(Exception):
    def __init__(self, status, error, detail=None):
        super().__init__(error)
        self.status, self.error, self.detail = status, error, detail

    def body(self):
        return {"error": self.error, **({"detail": self.detail} if self.detail else {})}


def runs_dir():
    folder = Path(os.environ.get("FX_RUNS_DIR", "/runtime/runs"))
    folder.mkdir(parents=True, exist_ok=True)
    return folder


def memory_db():
    return load_config().database.parent / "forecast-memory.sqlite3"


def _path(run_id):
    if not RUN_ID.fullmatch(run_id or ""):
        raise RunError(404, "run_not_found")
    return runs_dir() / (run_id + ".json")


def _load(run_id):
    try:
        return json.loads(_path(run_id).read_text(encoding="utf-8"))
    except FileNotFoundError:
        raise RunError(404, "run_not_found") from None


def _store(run):
    run["updated_at"] = datetime.now(timezone.utc).isoformat()
    atomic_write(_path(run["runId"]), json.dumps(run, ensure_ascii=False).encode("utf-8"))


def _lock(run_id, step):
    with _LOCKS_GUARD:
        return _LOCKS.setdefault((run_id, step), Lock())


def _cleanup():
    cutoff = time.time() - KEEP_SECONDS
    for path in runs_dir().glob("run-*.json"):
        try:
            if path.stat().st_mtime < cutoff:
                path.unlink()
        except OSError:
            pass


def _runner(path, payload):
    conn = http.client.HTTPConnection(*RUNNER, timeout=365)
    try:
        conn.request("POST", path, body=json.dumps(payload).encode("utf-8"),
                     headers={"Content-Type": "application/json"})
        reply = conn.getresponse()
        status, result = reply.status, json.loads(reply.read())
    except (OSError, ValueError, http.client.HTTPException):
        raise RunError(502, "codex_runner_unavailable") from None
    finally:
        conn.close()
    if status >= 300:
        raise RunError(status if status in (400, 409, 502, 503) else 502,
                       result.get("error", "codex_runner_failed") if isinstance(result, dict) else "codex_runner_failed")
    return result


def create_run():
    _cleanup()
    data = latest_market_data(for_analysis=True)
    if not any(chart["bars"] for chart in data["charts"]):
        raise RunError(503, "no_chart_observations")
    run_id = "run-" + datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "-" + secrets.token_hex(4)
    request = {"marketContext": data}
    try:
        data["forecastMemory"] = prepare_memory(memory_db(), request)
        memory_status = "read"
    except (OSError, sqlite3.Error, ValueError, TypeError, KeyError):
        data["forecastMemory"] = {}
        memory_status = "failed"
    # Experience rules ride along as their own section, apart from the prompt-file theory.
    data["experienceRules"] = experience.rules_for_context({c["symbol"] for c in data["charts"]})
    run = {"runId": run_id, "created_at": datetime.now(timezone.utc).isoformat(),
           "marketContext": data, "memory_status": memory_status}
    _store(run)
    return {
        "runId": run_id, "read_at": data["read_at"], "memory_status": memory_status,
        "charts": [{"symbol": c["symbol"], "freshness": c["freshness"], "captured_at": c.get("captured_at")}
                   for c in data["charts"]],
        "due_forecasts": len(data["forecastMemory"].get("due", [])),
        "experience_rules": len(data["experienceRules"]),
    }


def run_step(run_id, step):
    if step not in STEPS:
        raise RunError(404, "not_found")
    lock = _lock(run_id, step)
    if not lock.acquire(blocking=False):
        raise RunError(409, "step_already_running")
    try:
        run = _load(run_id)
        if step in run:
            return {**run[step]["summary"], "runId": run_id, "cached": True}
        result, summary = globals()["_" + step](run)
        # Two steps of one run may finish at the same time (Claude and Codex directions): reread and add
        # only this step, so neither overwrites the other.
        with _STORE_LOCK:
            run = _load(run_id)
            run[step] = {"result": result, "summary": summary,
                         "finished_at": datetime.now(timezone.utc).isoformat()}
            _store(run)
        return {**summary, "runId": run_id, "cached": False}
    finally:
        lock.release()


def _need(run, *steps):
    for step in steps:
        if step not in run:
            raise RunError(409, "previous_step_missing", step)
    return [run[step]["result"] for step in steps]


def _direction_lines(drawings):
    """Keep the manifest small: only the hand-drawn lines' kind, prices/times and a short note (no arrows)."""
    lines = []
    for obj in drawings.get("objects", []):
        if obj.get("kind") not in ("horizontal_line", "trend_line"):
            continue
        anchors = [{key: point[key] for key in ("time", "price") if key in point} for point in obj.get("anchors", [])]
        line = {"kind": obj["kind"], "anchors": anchors}
        frame = LINE_COLOR_FRAMES.get(obj.get("color"))
        if frame:
            line["frame"] = frame
        if obj.get("ray_right"):
            line["ray_right"] = True
        note = str(obj.get("description") or "").strip()
        if note:
            line["note"] = note[:60]
        lines.append(line)
    return {"captured_at": drawings.get("captured_at"), "projection": drawings.get("projection"), "lines": lines}


def _directions(run):
    """Claude's and Codex's six-hour directions, in parallel. Claude's result stays this step's result (as
    before); Codex's is stored as its own step, so a failure of one never loses or repeats the other."""
    codex = {}

    def run_codex():
        try:
            codex["summary"] = run_step(run["runId"], "codexdirections")
        except RunError as error:
            codex["error"] = error.error
        except Exception as error:  # noqa: BLE001 - Codex must not take Claude's forecast down with it
            codex["error"] = type(error).__name__

    worker = Thread(target=run_codex, daemon=True)
    worker.start()
    try:
        result, summary = _forecast(run, "claude")
    finally:
        worker.join()
    codex_summary = codex.get("summary") or {"error": codex.get("error", "codex_direction_failed")}
    summary["codex"] = {key: value for key, value in codex_summary.items() if key not in ("runId",)}
    return result, summary


def _codexdirections(run):
    return _forecast(run, "codex")


def _forecast(run, trader):
    """One AI reads the higher timeframes and outputs only the W1/D1/H4/H1 direction for the MT4 panels."""
    market = run["marketContext"]
    charts = [{**chart, "bars": {frame: rows for frame, rows in chart.get("bars", {}).items() if frame in DIRECTION_FRAMES},
               **({"main_pc_drawings": _direction_lines(chart["main_pc_drawings"])} if chart.get("main_pc_drawings") else {})}
              for chart in market["charts"]]
    context = {key: value for key, value in market.items() if key not in ("charts", "forecastMemory", "experienceRules")}
    if not any(chart.get("freshness") == "ready" for chart in charts):
        # Market closed (weekends) or no fresh data: nothing to forecast, so the AI is not asked (until 2026-12-06 it
        # was, every six hours of the weekend, only to answer that everything was stale). No slot, so nothing is
        # published or kept and the traders get no new_direction.
        summary = {"skipped": "no_ready_symbols", "trader": trader, "engine": None, "forecast_written": 0,
                   "readySymbols": [], "directions": [], "summary": "全銘柄のデータが古いため（市場の休み）、方向予測は行わなかった。"}
        return {"skipped": "no_ready_symbols"}, summary
    result = _runner("/directions", {"marketContext": {**context, "charts": charts}, "trader": trader})
    if not isinstance(result.get("slot"), str) or not isinstance(result.get("directions"), list):
        raise RunError(502, "invalid_directions")
    request = {"slot": result["slot"], "marketContext": market}
    try:
        written = publish_directions(load_config(), request, result, FORECAST_FILES[trader])
    except (OSError, KeyError, TypeError, ValueError):
        raise RunError(503, "forecast_publication_failed") from None
    summary = {
        "slot": result["slot"], "trader": trader, "engine": result.get("engine"), "forecast_written": written,
        "usage": result.get("usage"),
        "readySymbols": result.get("readySymbols", []),
        "directions": [{key: entry.get(key) for key in ("symbol", *DIRECTION_FRAMES, "reason")}
                       for entry in result["directions"]],
        "summary": result.get("summary", ""),
    }
    return result, summary


def _candidates(run):
    result = _runner("/candidates", {"marketContext": run["marketContext"]})
    if not all(isinstance(result.get(key), str) and result[key].strip() for key in ("slot", "buy", "sell", "instruction")):
        raise RunError(502, "invalid_candidates")
    summary = {"slot": result["slot"], "readySymbols": result.get("readySymbols", []),
               "engines": result.get("engines"), "buy": result["buy"], "sell": result["sell"]}
    return result, summary


def _judge(run):
    (cand,) = _need(run, "candidates")
    request = {"slot": cand["slot"], "marketContext": cand["marketContext"],
               "buy": cand["buy"], "sell": cand["sell"], "instruction": cand["instruction"]}
    verdict = _runner("/judge", request)
    if (verdict.get("decision") not in ("buy", "sell", "hold") or not isinstance(verdict.get("symbol"), str)
            or not isinstance(verdict.get("reason"), str) or not verdict["reason"].strip()
            or not isinstance(verdict.get("htmlReview"), list) or not isinstance(verdict.get("forecastFeedback"), list)):
        raise RunError(502, "invalid_judgment")
    try:
        forecast_written = publish_directions(load_config(), request, verdict)
    except (OSError, KeyError, TypeError, ValueError):
        raise RunError(503, "forecast_publication_failed") from None
    try:
        save_memory(memory_db(), request, verdict)
        memory_status = "saved"
    except (OSError, sqlite3.Error, ValueError, TypeError, KeyError):
        memory_status = "failed"
    ready = cand.get("readySymbols", [])
    try:
        experience_result = experience.record_decision(cand["slot"], cand["marketContext"], verdict, ready)
    except (OSError, sqlite3.Error, ValueError, TypeError, KeyError):
        experience_result = {"recorded": False, "used_rules": [], "error": "experience_store_failed"}
    summary = {
        "slot": cand["slot"], "engine": verdict.get("engine"),
        "decision": verdict["decision"], "symbol": verdict["symbol"],
        "reason": verdict["reason"], "symbolReady": verdict["decision"] == "hold" or verdict["symbol"] in ready,
        "forecast_written": forecast_written, "memory_status": memory_status,
        "forecast_feedback": len(verdict["forecastFeedback"]),
        "used_rules": experience_result.get("used_rules", []),
        "decision_recorded": experience_result.get("recorded", False),
    }
    return verdict, summary


def _decision(run):
    cand, verdict = _need(run, "candidates", "judge")
    saved = _runner("/decisions", {
        "slot": cand["slot"], "decision": verdict["decision"], "symbol": verdict["symbol"],
        "reason": verdict["reason"], "buy": cand["buy"], "sell": cand["sell"],
        "readySymbols": cand.get("readySymbols", []),
    })
    return saved, {"slot": cand["slot"], "path": saved.get("path"), "status": saved.get("status"),
                   "decision": saved.get("decision", verdict["decision"])}


def run_review():
    """Weekly: measure due records, let the reviewer AI propose rules, apply the adoption rules."""
    evaluated = experience.evaluate_records()
    material = experience.review_input()
    if not material["records"] and not material["forecasts"]:
        summary = experience.apply_review(material, {}, engine=None)
        return {"evaluated": evaluated, "review": summary, "engine": None, "skipped": "no_evidence",
                "markdown": experience.summary_markdown()}
    result = _runner("/review-experience", {"material": material})
    summary = experience.apply_review(material, result, engine=result.get("engine"))
    return {"evaluated": evaluated, "review": summary, "engine": result.get("engine"),
            "notes": str(result.get("notes", ""))[:2000], "markdown": experience.summary_markdown()}


def _html(run):
    cand, verdict, saved = _need(run, "candidates", "judge", "decision")
    payload = {"saved": saved, "slot": cand["slot"], "marketContext": cand["marketContext"],
               "htmlReview": verdict["htmlReview"]}
    try:
        with REVIEW_LOCK:
            result = export_workflow_review(load_config().review_output_dir, REVIEW_TEMPLATE, payload)
    except (AttributeError, KeyError, TypeError, ValueError):
        raise RunError(400, "invalid_html_review") from None
    except OSError:
        raise RunError(503, "html_review_unavailable") from None
    return result, {"slot": cand["slot"], **result}
