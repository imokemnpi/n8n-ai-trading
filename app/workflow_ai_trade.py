"""Stage 2: the AIs' own virtual trading. Two traders side by side, each with its own account and memory:
Claude (account "ai") and Codex (account "codex"). The flow is shared; only the engine, the account, the
state and the experience rules are per trader.

n8n calls POST /ai-trade/tick every 5 minutes after the collection. The tick:
1. moves both AI accounts on real bars (fills, exits, expiry, weekend close): workflow_account.track.
2. decides for each trader, without any AI, whether it should be woken. Reasons:
   - "start":         nothing has been decided yet,
   - "wake_time":     the wake-up time the trader chose last time has come,
   - "price_alert":   a closed M5 bar touched a price the trader asked to watch,
   - "account_event": one of its orders filled / was rejected / expired, or a position closed,
   - "new_direction": a new six-hour direction forecast was published.
3. only then, within the limits (no calls on Saturday/Sunday JST, at most DAILY_CALLS calls per JST day and
   trader, MIN_GAP between its calls, market data ready), asks the runner (/ai-trade, with "trader") for a decision.
   The two traders are called at the same time (separate threads, separate runner locks).
4. checks the reply against the virtual-account rules, places or cancels orders, and stores the call
   (reasons, a summary of the input, the reply and what was applied) so the next call gets the results.

A trader can only place new orders and cancel its own pending orders: no stop changes, no early exits.

Execution (2026-12-06): once POST /ai-trade/broker {"enabled": true} is set, accepted orders go to the MT4 demo
account through the Sub-PC trading EA (workflow_broker; Claude magic 2601, Codex 2602) and its report decides the
fills and exits; the results land in the same orders / trades rows, so the events, the memory and the page stay the
same. Until then (or after {"enabled": false}) the virtual bar replay of workflow_account is used.

Long-term memory = the experience store (workflow_experience, forecast-memory.sqlite3). Every tick mirrors the
AI trades (AT<id> = Claude, CT<id> = Codex) and the user's practice trades (PR<id>) into its records with their
real result. Each trader gets only its own active and candidate rules and cites the ones it used per order.

Review (a separate role per trader, same engine as the trader, outside the trading call budget and the weekday
limit): once REVIEW_EVERY finished records of that trader's own trades and of practice have not been reviewed
by it, or records + half a point per decision (each finished call, skips included, with what the price did in
the 4 and 12 hours after it) reach REVIEW_POINTS, the runner's /ai-review reads them with the trader's rules and
proposes new rules, support/contradiction and retirements. Decisions have no R of their own; the what-ifs do
(workflow_whatif, 2026-12-12): the order a trader writes down when it skips (skipPlans), its orders that never
filled, and the reviewer's own idea for a big move that was missed (missedPlans), all replayed on the bars. Adoption (3 supports) and retirement (win rate, losing streak) stay mechanical in
workflow_experience.
"""
import http.client
import json
import os
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from threading import Lock

from fx_analyzer_mcp.bridge import load_config
from market_data import ReadOnlyEventStore, latest_market_data
from workflow_memory import as_time, valid_price
import workflow_account as account
import workflow_broker as broker
import workflow_compare as compare
import workflow_experience as experience
import workflow_whatif as whatif


@dataclass(frozen=True)
class Trader:
    name: str          # "claude" | "codex": runner "trader", experience owner
    account: str       # virtual account
    label: str         # shown on the page
    call_prefix: str   # call ids (and so order/trade ids) start with this
    record_prefix: str  # experience record ids: prefix + trade id
    kind: str          # experience record kind of its trades
    state_key: str     # row in ai_state
    direction_step: str  # its own six-hour direction forecast: the step of the run file that holds it


TRADERS = {
    "claude": Trader("claude", "ai", "Claude", "ai-", "AT", "ai_trade", "state", "directions"),
    "codex": Trader("codex", "codex", "Codex", "cx-", "CT", "codex_trade", "state:codex", "codexdirections"),
}
ACCOUNT = "ai"  # the Claude trader's account (kept for callers that predate Codex)
SYMBOLS = ("GOLD#", "USDJPY#", "GBPUSD#")
DAILY_CALLS = 24  # per trader and JST day (12 until 2026-12-05; raised to see the real usage)
MIN_GAP = timedelta(minutes=15)
# 4:00-8:00 JST (user decision 2026-12-05): the thinnest hours, between the New York close and Tokyo. Only the
# trader's own fills and closes wake it then; wake times, price alerts and new directions keep (the alert check
# looks back ALERT_BARS bars) and wake it at 8:00. Orders still fill. A mechanical rule, not taught as a view.
QUIET_HOURS_JST = (4, 8)
URGENT_EVENTS = {"filled", "closed"}
RETRY_AFTER = timedelta(minutes=30)
WAKE_MINUTES = (15, 360)
MAX_ORDERS, MAX_ALERTS, MAX_CANCELS = 3, 6, 10
EXAMPLES = 6
CONTEXT_LIMITS = {"D1": 100, "H4": 150, "H1": 200, "M15": 200, "M5": 300}
ALERT_BARS = 150
JST = timezone(timedelta(hours=9))
RUNNER = ("127.0.0.1", 8081)
CALL_LOCKS = {name: Lock() for name in TRADERS}
REVIEW_LOCKS = {name: Lock() for name in TRADERS}
REVIEW_EVERY = 10
REVIEW_MAX_RECORDS = 50
REVIEW_EARLIER = 30
# 2026-12-07 (user decision): the trader's decisions (every finished call, skips included) are review material too,
# with what the price did afterwards, so the reviewer can ask whether it was too careful or should have entered.
# A review runs at REVIEW_EVERY finished records, or when records (1 point) + decisions (0.5) reach REVIEW_POINTS.
# A decision counts once its HINDSIGHT window has passed.
REVIEW_POINTS = 30
DECISION_POINT = 0.5
REVIEW_MAX_DECISIONS = 80
HINDSIGHT = (timedelta(hours=4), timedelta(hours=12))
REVIEW_MAX_WHATIFS = 60  # per review; this many waiting also starts one, so they cannot pile up
MOVES_KEPT = timedelta(days=10)
WHATIF_BARS = 1500  # M5 bars: about five trading days, what the collector keeps

SCHEMA = """
CREATE TABLE IF NOT EXISTS ai_state(key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS ai_calls(
  id TEXT PRIMARY KEY, called_at TEXT NOT NULL, finished_at TEXT, status TEXT NOT NULL,
  reasons TEXT NOT NULL, input TEXT NOT NULL DEFAULT '{}', reply TEXT, applied TEXT, error TEXT, engine TEXT);
CREATE INDEX IF NOT EXISTS ai_calls_time ON ai_calls(called_at);
CREATE TABLE IF NOT EXISTS ai_order_meta(order_id TEXT PRIMARY KEY, used_rules TEXT NOT NULL DEFAULT '[]',
  timeframe TEXT);
CREATE TABLE IF NOT EXISTS ai_reviews(
  id TEXT PRIMARY KEY, started_at TEXT NOT NULL, finished_at TEXT, status TEXT NOT NULL,
  records TEXT NOT NULL DEFAULT '[]', reply TEXT, applied TEXT, error TEXT, engine TEXT);
CREATE TABLE IF NOT EXISTS ai_review_records(record_id TEXT PRIMARY KEY, review_id TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS ai_review_marks(trader TEXT NOT NULL, record_id TEXT NOT NULL, review_id TEXT NOT NULL,
  PRIMARY KEY(trader, record_id));
CREATE TABLE IF NOT EXISTS ai_directions(slot TEXT PRIMARY KEY, recorded_at TEXT NOT NULL, summary TEXT NOT NULL DEFAULT '',
  directions TEXT NOT NULL DEFAULT '[]', engine TEXT);
CREATE TABLE IF NOT EXISTS ai_trader_directions(trader TEXT NOT NULL, slot TEXT NOT NULL, recorded_at TEXT NOT NULL,
  summary TEXT NOT NULL DEFAULT '', directions TEXT NOT NULL DEFAULT '[]', engine TEXT, PRIMARY KEY(trader, slot));
CREATE TABLE IF NOT EXISTS ai_meetings(id TEXT PRIMARY KEY, started_at TEXT NOT NULL, finished_at TEXT,
  status TEXT NOT NULL, result TEXT);
CREATE TABLE IF NOT EXISTS ai_meeting_rules(id TEXT PRIMARY KEY, trader TEXT NOT NULL, text TEXT NOT NULL,
  why TEXT NOT NULL DEFAULT '', replaces TEXT NOT NULL DEFAULT '', adopted_at TEXT NOT NULL, status TEXT NOT NULL,
  judged_at TEXT, result TEXT, trial_at TEXT);
CREATE TABLE IF NOT EXISTS ai_direction_usage(trader TEXT NOT NULL, slot TEXT NOT NULL, usage TEXT NOT NULL,
  PRIMARY KEY(trader, slot));
"""
EMPTY_STATE = {"wake_at": None, "alerts": [], "memo": "", "known": {}, "direction_slot": None,
               "last_call_at": None, "last_call_id": None, "retry_after": None,
               "review_notes": "", "review_retry_after": None, "moves_since": None, "moves_shown": []}


class TickError(Exception):
    def __init__(self, status, error):
        super().__init__(error)
        self.status, self.error = status, error


def _now():
    return datetime.now(timezone.utc)


def _iso(moment):
    return moment.isoformat() if moment else None


def _ceil5(moment):
    """Start of the next M5 bar (orders and alerts only count bars that open after the decision)."""
    floor = moment.replace(second=0, microsecond=0) - timedelta(minutes=moment.minute % 5)
    return floor if floor == moment else floor + timedelta(minutes=5)


def week_of(moment):
    """Monday of the JST week (Saturday and Sunday belong to the week that just ended), like FX-Review."""
    day = moment.astimezone(JST).date()
    return day - timedelta(days=day.weekday())


def week_file(monday):
    """FX-AiTrade-2026-1130-1204.HTML: one page per week, named Monday-Friday like FX-Review-2026-1130-1204.HTML."""
    return f"FX-AiTrade-{monday:%Y-%m%d}-{monday + timedelta(days=4):%m%d}.HTML"


def connection(path=None):
    db = account.connection(path)
    db.executescript(SCHEMA)
    for table in ("ai_calls", "ai_reviews"):
        if "trader" not in {row[1] for row in db.execute(f"PRAGMA table_info({table})")}:
            # Rows from before the Codex trader are Claude's.
            db.execute(f"ALTER TABLE {table} ADD COLUMN trader TEXT NOT NULL DEFAULT 'claude'")
            db.execute("INSERT OR IGNORE INTO ai_review_marks(trader,record_id,review_id) "
                       "SELECT 'claude',record_id,review_id FROM ai_review_records")
            db.commit()
    if "trial_at" not in {row[1] for row in db.execute("PRAGMA table_info(ai_meeting_rules)")}:
        try:
            db.execute("ALTER TABLE ai_meeting_rules ADD COLUMN trial_at TEXT")  # when the comparison was passed
            db.commit()
        except sqlite3.OperationalError:
            pass
    if "entry" not in {row[1] for row in db.execute("PRAGMA table_info(ai_order_meta)")}:
        try:
            db.execute("ALTER TABLE ai_order_meta ADD COLUMN entry TEXT")  # 'limit' | 'stop' (2026-12-06)
            db.commit()
        except sqlite3.OperationalError:
            pass  # the other trader's thread added it at the same moment
    if not db.execute("SELECT 1 FROM ai_trader_directions LIMIT 1").fetchone():
        # ai_directions held Claude's forecasts only, from before each trader had its own.
        db.execute("INSERT OR IGNORE INTO ai_trader_directions(trader,slot,recorded_at,summary,directions,engine) "
                   "SELECT 'claude',slot,recorded_at,summary,directions,engine FROM ai_directions")
        db.commit()
    return db


def load_state(db, trader=TRADERS["claude"]):
    row = db.execute("SELECT value FROM ai_state WHERE key=?", (trader.state_key,)).fetchone()
    return {**EMPTY_STATE, **(json.loads(row[0]) if row else {})}


def save_state(db, state, trader=TRADERS["claude"]):
    db.execute("INSERT INTO ai_state(key,value) VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
               (trader.state_key, json.dumps(state, ensure_ascii=False)))


# ---- what happened since the last call ------------------------------------------------------

def snapshot(db, trader):
    """Status of every order ("o:<id>") and trade ("t:<id>") of the trader's account, to spot changes."""
    known = {"o:" + r["id"]: r["status"] for r in db.execute("SELECT id,status FROM orders WHERE account=?",
                                                              (trader.account,))}
    known.update({"t:" + r["id"]: r["status"] for r in db.execute("SELECT id,status FROM trades WHERE account=?",
                                                                   (trader.account,))})
    return known


def account_events(db, known, trader):
    events = []
    for order in db.execute("SELECT * FROM orders WHERE account=? ORDER BY placed_at", (trader.account,)):
        before = known.get("o:" + order["id"])
        if before is None or before == order["status"] or order["status"] in ("pending", "cancelled"):
            continue
        if order["status"] == "filled":
            events.append({"type": "filled", "orderId": order["id"], "symbol": order["symbol"], "side": order["side"],
                           "price": order["price"], "at": order["filled_at"]})
        else:
            events.append({"type": order["status"], "orderId": order["id"], "symbol": order["symbol"],
                           "side": order["side"], "price": order["price"],
                           **({"reason": order["reject_reason"]} if order["reject_reason"] else {})})
    for trade in db.execute("SELECT * FROM trades WHERE account=? AND status='closed' ORDER BY exit_time",
                            (trader.account,)):
        if known.get("t:" + trade["id"]) != "closed":
            events.append({"type": "closed", "tradeId": trade["id"], "symbol": trade["symbol"], "side": trade["side"],
                           "entry": trade["entry_price"], "exit": trade["exit_price"], "exitReason": trade["exit_reason"],
                           "r": trade["r"], "at": trade["exit_time"]})
    return events


def latest_direction(trader=TRADERS["claude"]):
    """Summary of the newest six-hour run that has this trader's own direction forecast, or None."""
    folder = Path(os.environ.get("FX_RUNS_DIR", "/runtime/runs"))
    for path in sorted(folder.glob("run-*.json"), reverse=True)[:8]:
        try:
            run = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            continue
        summary = (run.get(trader.direction_step) or {}).get("summary")
        if summary and isinstance(summary.get("slot"), str):
            return {"slot": summary["slot"], "summary": summary.get("summary", ""),
                    "directions": [d for d in summary.get("directions", []) if d.get("symbol") in SYMBOLS]}
    return None


def keep_directions(db, now):
    """Copies each trader's new six-hour direction forecasts from the run files into ai_trader_directions
    (the run files are pruned).

    Returns how many slots were added. Reads newest first and, per trader, stops at the first slot already kept."""
    folder = Path(os.environ.get("FX_RUNS_DIR", "/runtime/runs"))
    added = 0
    runs = []
    for path in sorted(folder.glob("run-*.json"), reverse=True)[:8]:
        try:
            runs.append(json.loads(path.read_text(encoding="utf-8")))
        except (OSError, ValueError):
            continue
    for trader in TRADERS.values():
        for run in runs:
            summary = (run.get(trader.direction_step) or {}).get("summary")
            if not (summary and isinstance(summary.get("slot"), str)):
                continue
            if db.execute("SELECT 1 FROM ai_trader_directions WHERE trader=? AND slot=?",
                          (trader.name, summary["slot"])).fetchone():
                break
            directions = [{k: d.get(k) for k in ("symbol", "W1", "D1", "H4", "H1", "reason")}
                          for d in summary.get("directions", []) if d.get("symbol") in SYMBOLS]
            db.execute("INSERT INTO ai_trader_directions(trader,slot,recorded_at,summary,directions,engine) "
                       "VALUES(?,?,?,?,?,?)",
                       (trader.name, summary["slot"], now.isoformat(), str(summary.get("summary", ""))[:4000],
                        json.dumps(directions, ensure_ascii=False), summary.get("engine")))
            if isinstance(summary.get("usage"), dict):
                db.execute("INSERT OR IGNORE INTO ai_direction_usage(trader,slot,usage) VALUES(?,?,?)",
                           (trader.name, summary["slot"], json.dumps(summary["usage"])))
            added += 1
    if added:
        db.commit()
    return added


def recent_bars(store, target, frame="M5", count=ALERT_BARS):
    """Closed bars, oldest first, as (open_time, open, high, low, close)."""
    context = store.analysis_context(target["source_id"], target["chart_id"], target["symbol"], {frame: count})
    rows = []
    for bar in context.get("bars", {}).get(frame, []):
        opened = as_time(bar.get("open_time"))
        values = [bar.get(key) for key in ("open", "high", "low", "close")]
        if opened is not None and bar.get("is_closed") is True and all(valid_price(v) for v in values):
            rows.append((opened, *values))
    return sorted(rows)


def alert_hits(state, store, targets):
    hits = []
    for alert in state.get("alerts", []):
        target, since = targets.get(alert.get("symbol")), as_time(alert.get("set_at"))
        if target is None or since is None:
            continue
        start = _ceil5(since)
        for bar in recent_bars(store, target):
            if bar[0] < start:
                continue
            if (alert["direction"] == "above" and bar[2] >= alert["price"]) or (
                    alert["direction"] == "below" and bar[3] <= alert["price"]):
                hits.append({"type": "price_alert", **{k: alert[k] for k in ("symbol", "direction", "price", "note")},
                             "bar": _iso(bar[0])})
                break
    return hits


def wake_reasons(db, state, store, targets, now, trader=TRADERS["claude"]):
    if state["last_call_at"] is None:
        return [{"type": "start"}]
    reasons = []
    wake_at = as_time(state.get("wake_at"))
    if wake_at is not None and wake_at <= now:
        reasons.append({"type": "wake_time", "at": state["wake_at"]})
    reasons += alert_hits(state, store, targets)
    events = account_events(db, state.get("known", {}), trader)
    if events:
        reasons.append({"type": "account_event", "events": events})
    direction = latest_direction(trader)
    if direction and direction["slot"] != state.get("direction_slot"):
        reasons.append({"type": "new_direction", "slot": direction["slot"]})
    return reasons


def calls_today(db, now, trader=TRADERS["claude"]):
    day = now.astimezone(JST).replace(hour=0, minute=0, second=0, microsecond=0).astimezone(timezone.utc)
    return db.execute("SELECT COUNT(*) FROM ai_calls WHERE called_at>=? AND status!='skipped' AND trader=?",
                      (day.isoformat(), trader.name)).fetchone()[0]


def quiet_hours(now):
    return QUIET_HOURS_JST[0] <= now.astimezone(JST).hour < QUIET_HOURS_JST[1]


def urgent(reason):
    """Wakes the trader even in the quiet hours: the first call, or one of its orders filled / a position closed
    (a rejection or an expiry waits until 8:00, as the prompt says; fixed 2026-12-06)."""
    if reason["type"] == "start":
        return True
    return reason["type"] == "account_event" and any(e["type"] in URGENT_EVENTS for e in reason.get("events", []))


def blocked_by(db, state, now, trader=TRADERS["claude"]):
    if now.astimezone(JST).weekday() >= 5:
        return "weekend"
    retry = as_time(state.get("retry_after"))
    if retry is not None and now < retry:
        return "retry_wait"
    last = db.execute("SELECT called_at FROM ai_calls WHERE trader=? ORDER BY called_at DESC LIMIT 1",
                      (trader.name,)).fetchone()
    if last and now < as_time(last[0]) + MIN_GAP:
        return "min_gap"
    if calls_today(db, now, trader) >= DAILY_CALLS:
        return "daily_limit"
    return None


# ---- the call ---------------------------------------------------------------------------------

def _trim_chart(chart):
    from workflow_runs import _direction_lines  # local import: keeps this module importable without runs
    bars = {}
    for frame, limit in CONTEXT_LIMITS.items():
        rows = sorted(chart.get("bars", {}).get(frame, []), key=lambda b: str(b.get("open_time")), reverse=True)
        if rows:
            bars[frame] = rows[:limit]
    trimmed = {key: chart.get(key) for key in ("source_id", "chart_id", "symbol", "freshness", "captured_at", "last_tick_at")}
    trimmed["bars"] = bars
    if chart.get("main_pc_drawings"):
        trimmed["main_pc_drawings"] = _direction_lines(chart["main_pc_drawings"])
    return trimmed


def _price_now(chart):
    rows = sorted(chart["bars"].get("M5", []), key=lambda b: str(b.get("open_time")), reverse=True)
    if not rows:
        return None
    closed = next((b for b in rows if b.get("is_closed") is True), None)
    return {"price": rows[0].get("close"), "bar": rows[0].get("open_time"),
            "lastClosedM5": closed and closed.get("open_time")}


def account_view(db, prices, trader=TRADERS["claude"]):
    def current_r(trade):
        price = (prices.get(trade["symbol"]) or {}).get("price")
        return account.r_multiple(trade["side"], trade["entry_price"], trade["sl"], price) if valid_price(price) else None

    name = trader.account
    open_trades = [{**dict(t), "currentR": current_r(t)} for t in db.execute(
        "SELECT id,symbol,side,entry_time,entry_price,sl,tp FROM trades WHERE account=? AND status='open'", (name,))]
    pending = [dict(r) for r in db.execute(
        """SELECT id,symbol,side,price,sl,tp,placed_at,expires_at,substr(rationale,1,300) AS reason
           FROM orders WHERE account=? AND status='pending' ORDER BY placed_at""", (name,))]
    recent = [dict(r) for r in db.execute(
        """SELECT t.id,t.symbol,t.side,t.entry_time,t.entry_price,t.sl,t.tp,t.exit_time,t.exit_price,t.exit_reason,t.r,
                  substr(o.rationale,1,300) AS reason
           FROM trades t LEFT JOIN orders o ON o.id=t.id
           WHERE t.account=? AND t.status='closed' ORDER BY t.exit_time DESC LIMIT 10""", (name,))]
    closed = [r["r"] for r in db.execute(
        "SELECT r FROM trades WHERE account=? AND status='closed' AND r IS NOT NULL ORDER BY exit_time", (name,))]
    total = peak = drawdown = 0.0
    for r in closed:
        total += r
        peak = max(peak, total)
        drawdown = max(drawdown, peak - total)
    stats = {"trades": len(closed), "wins": sum(r > 0 for r in closed), "totalR": round(total, 2),
             "maxDrawdownR": round(drawdown, 2)}
    return {"account": name, "open": open_trades, "pending": pending, "recentClosed": recent, "stats": stats}


def _execution(db, trader, now):
    """Where the orders go: the MT4 demo account (real spread; bid/ask and the broker's minimum distance) or the
    virtual bar replay."""
    if not broker.enabled(db, trader.account):
        return {"mode": "virtual"}
    report = broker.read_report()
    return {"mode": "demo", "problem": broker.online(report, now), "quotes": broker.quotes(report, SYMBOLS),
            "money": broker.money(db, trader.account, report), "riskPerTrade": broker.RISK_FRACTION,
            "currency": (report or {}).get("account", {}).get("currency") if report else None}


def sync_experience(db, exp_path=None):
    """Mirror both AI accounts' trades and the practice trades (incl. real-trade replays) into the experience records."""
    trades = []
    for trader in TRADERS.values():
        for row in db.execute(
                """SELECT t.*, o.rationale, o.source_ref, m.used_rules FROM trades t
                   LEFT JOIN orders o ON o.id=t.id LEFT JOIN ai_order_meta m ON m.order_id=t.id
                   WHERE t.account=?""", (trader.account,)):
            trades.append({**dict(row), "record_id": trader.record_prefix + row["id"], "kind": trader.kind,
                           "slot": row["source_ref"], "used_rules": json.loads(row["used_rules"] or "[]")})
    for row in db.execute(
            """SELECT *, json_extract(detail,'$.rationale') AS rationale, json_extract(detail,'$.timeframe') AS tf
               FROM trades WHERE account IN ('practice','user') AND json_extract(detail,'$.practice')"""):
        rationale = (f"[{row['tf']}] " if row["tf"] else "") + (row["rationale"] or "")
        trades.append({**dict(row), "record_id": "PR" + row["id"], "kind": "practice", "rationale": rationale,
                       "source_ref": "account:" + row["account"], "slot": "practice", "used_rules": []})
    return experience.sync_trades(trades, exp_path)


def practice_examples(db):
    rows = db.execute(
        """SELECT symbol,side,entry_time,entry_price,sl,tp,exit_price,exit_reason,r,
                  json_extract(detail,'$.timeframe') AS timeframe, json_extract(detail,'$.rationale') AS rationale
           FROM trades WHERE account='practice' AND status='closed'
             AND coalesce(json_extract(detail,'$.rationale'),'')!='' ORDER BY entry_time DESC LIMIT ?""", (EXAMPLES,))
    return [{**dict(r), "rationale": (r["rationale"] or "")[:600]} for r in rows]


def _runner(payload, route="/ai-trade"):
    conn = http.client.HTTPConnection(*RUNNER, timeout=400)
    try:
        conn.request("POST", route, body=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
                     headers={"Content-Type": "application/json"})
        reply = conn.getresponse()
        status, result = reply.status, json.loads(reply.read())
    except (OSError, ValueError, http.client.HTTPException):
        raise TickError(502, "runner_unavailable") from None
    finally:
        conn.close()
    if status >= 300:
        error = result.get("error", "runner_failed") if isinstance(result, dict) else "runner_failed"
        raise TickError(status if status in (409, 502, 503) else 502, error)
    return result


def _number(value):
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not valid_price(value) or value <= 0:
        return None
    return float(value)


def _reject(db, order_id, symbol, side, price, sl, tp, placed_at, reason_text, call_id, reason, trader):
    db.execute("""INSERT OR IGNORE INTO orders(id,account,symbol,side,price,sl,tp,placed_at,expires_at,rationale,source_ref,
                  created,status,reject_reason) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,'rejected',?)""",
               (order_id, trader.account, str(symbol)[:40], side if side in ("buy", "sell") else "buy", price or 0, sl, tp,
                placed_at.isoformat(), (placed_at + account.ORDER_LIFETIME).isoformat(), str(reason_text)[:4000],
                call_id, _now().isoformat(), reason))


def _reference_price(report, prices, symbol, side, demo):
    """The price an order is compared with: the demo account's ask (buy) / bid (sell), else the last M5 close."""
    if demo:
        quote = (report or {}).get("symbols", {}).get(symbol) or {}
        value = quote.get("ask") if side == "buy" else quote.get("bid")
    else:
        value = ((prices or {}).get(symbol) or {}).get("price")
    return float(value) if valid_price(value) and value > 0 else None


def _entry_side_ok(side, entry, price, current):
    better = price < current if side == "buy" else price > current
    return better if entry == "limit" else not better and price != current


def apply_reply(db, reply, call_id, ready, now, rule_ids=frozenset(), trader=TRADERS["claude"], prices=None):
    """Validate the reply against the account rules and write it. Returns what was done."""
    name = trader.account
    demo = broker.enabled(db, name)
    report = broker.read_report() if demo else None
    # On the demo account an order is live from now; the virtual account counts bars that open after the decision.
    placed_at = now if demo else _ceil5(now)
    applied = {"placed_at": placed_at.isoformat(), "orders": [], "cancels": [], "execution": "demo" if demo else "virtual"}
    for item in (reply.get("cancels") or [])[:MAX_CANCELS]:
        order_id = str(item.get("orderId", ""))
        is_demo_order = db.execute("SELECT 1 FROM broker_orders WHERE order_id=?", (order_id,)).fetchone()
        pending = db.execute("SELECT 1 FROM orders WHERE id=? AND account=? AND status='pending'",
                             (order_id, name)).fetchone()
        if pending and is_demo_order:
            # The EA deletes it; the next report turns it into "cancelled" (or "filled" if it was too late).
            done = broker.request_cancel(db, order_id, "cancelled", now)
        else:
            done = db.execute("UPDATE orders SET status='cancelled' WHERE id=? AND account=? AND status='pending'",
                              (order_id, name)).rowcount
        applied["cancels"].append({"orderId": order_id, "cancelled": bool(done),
                                   **({} if done else {"reason": "not_pending"})})
    for index, item in enumerate((reply.get("orders") or [])[:MAX_ORDERS], 1):
        order_id = f"{call_id}-{index}"
        symbol, side, entry = item.get("symbol"), item.get("side"), item.get("entry")
        price, sl, tp = _number(item.get("price")), _number(item.get("sl")), _number(item.get("tp"))
        text = (f"[{item.get('timeframe', '')}] " if item.get("timeframe") else "") + str(item.get("reason", ""))
        reason = None
        if symbol not in SYMBOLS:
            reason = "symbol_not_allowed"
        elif symbol not in ready:
            reason = "market_not_ready"
        elif side not in ("buy", "sell") or price is None or sl is None:
            reason = "invalid_order"
        elif item.get("tp") is not None and tp is None:
            reason = "invalid_order"
        elif entry is not None and entry not in ("limit", "stop"):
            reason = "invalid_order"
        else:
            reason = account.check_order(side, price, sl, tp)
            # Fixed by the user, so enforced here and not only asked for in the prompt (2026-12-12).
            if reason is None and tp is None:
                reason = "no_target"
            elif reason is None and abs(tp - price) < whatif.MIN_REWARD * abs(price - sl):
                reason = "target_too_close"
        if reason is None and entry is not None:
            # A limit waits on the better side of the price, a stop on the worse side. If the price has already
            # gone past it while the trader was thinking, the order is refused rather than turned into the other kind.
            current = _reference_price(report, prices, symbol, side, demo)
            if current is not None and not _entry_side_ok(side, entry, price, current):
                reason = "price_passed"
        if reason is None and db.execute("SELECT 1 FROM trades WHERE account=? AND symbol=? AND status='open'",
                                         (name, symbol)).fetchone():
            reason = "position_open"
        if reason is None and db.execute(
                """SELECT 1 FROM orders o LEFT JOIN broker_orders b ON b.order_id=o.id
                   WHERE o.account=? AND o.symbol=? AND o.status='pending' AND b.cancel_sent_at IS NULL""",
                (name, symbol)).fetchone():
            reason = "order_pending"  # an order being cancelled on the demo account does not count
        if reason is None and placed_at + (broker.WEEKEND_MARGIN if demo else account.M5) > account.weekend_cutoff(placed_at):
            reason = "weekend"
        if reason is None and demo:
            reason = broker.check_place(report, symbol, side, price, sl, tp, now)
        if reason:
            _reject(db, order_id, symbol, side, price, sl, tp, placed_at, text, call_id, reason, trader)
        else:
            account.place_order(db, order_id, name, symbol, side, price, sl, tp, placed_at, text, call_id)
            if demo:
                broker.send_place(db, order_id, name, symbol, side, price, sl, tp,
                                  placed_at + account.ORDER_LIFETIME, now, report, entry)
        used = [r for r in dict.fromkeys(item.get("usedRules") or []) if isinstance(r, str) and r in rule_ids][:10]
        db.execute("INSERT OR REPLACE INTO ai_order_meta(order_id,used_rules,timeframe,entry) VALUES(?,?,?,?)",
                   (order_id, json.dumps(used), str(item.get("timeframe") or "")[:8],
                    entry if entry in ("limit", "stop") else None))
        applied["orders"].append({"orderId": order_id, "symbol": symbol, "side": side, "entry": entry,
                                  "price": price, "sl": sl, "tp": tp,
                                  "usedRules": used, "accepted": reason is None, **({"reason": reason} if reason else {})})
    minutes = reply.get("nextWakeMinutes")
    minutes = minutes if isinstance(minutes, int) and not isinstance(minutes, bool) else 60
    minutes = min(max(minutes, WAKE_MINUTES[0]), WAKE_MINUTES[1])
    alerts = []
    for item in (reply.get("priceAlerts") or [])[:MAX_ALERTS]:
        price = _number(item.get("price"))
        if item.get("symbol") in SYMBOLS and item.get("direction") in ("above", "below") and price is not None:
            alerts.append({"symbol": item["symbol"], "direction": item["direction"], "price": price,
                           "note": str(item.get("note", ""))[:200], "set_at": now.isoformat()})
    applied["wake_at"] = (now + timedelta(minutes=minutes)).isoformat()
    applied["alerts"] = alerts
    return applied


def reviewed_ids(db, trader):
    return {row[0] for row in db.execute("SELECT record_id FROM ai_review_marks WHERE trader=?", (trader.name,))}


def _closed_bars(chart, frame):
    """Closed bars of one frame, oldest first, as (open_time, open, high, low, close)."""
    rows = {}
    for bar in chart.get("bars", {}).get(frame, []):
        opened = as_time(bar.get("open_time"))
        values = [bar.get(key) for key in ("open", "high", "low", "close")]
        if opened is not None and bar.get("is_closed") is True and all(valid_price(v) for v in values):
            rows[opened] = (opened, *values)
    return [rows[key] for key in sorted(rows)]


def measures(charts):
    """Per symbol, what a trader would otherwise have to count from the candles (2026-12-14): the average high-low of the
    last closed H1 / M15 bars, and the swing lows and highs among the last 20 closed M15 and H1 bars (lower / higher
    than the bar on each side), newest first."""
    out = {}
    for chart in charts:
        item = {}
        for frame, counts in (("H1", (3, 10, 20)), ("M15", (10, 20))):
            bars = _closed_bars(chart, frame)
            if len(bars) < 20:
                continue
            for n in counts:
                item[f"{frame}_average_range_{n}"] = float(f"{sum(b[2] - b[3] for b in bars[-n:]) / n:.4g}")
            last = bars[-20:]
            middle = range(len(last) - 2, 0, -1)
            jst = lambda b: b[0].astimezone(JST).strftime("%m/%d %H:%M")
            item[f"{frame}_swing_lows"] = [{"price": last[i][3], "bar_jst": jst(last[i])} for i in middle
                                           if last[i][3] < min(last[i - 1][3], last[i + 1][3])]
            item[f"{frame}_swing_highs"] = [{"price": last[i][2], "bar_jst": jst(last[i])} for i in middle
                                            if last[i][2] > max(last[i - 1][2], last[i + 1][2])]
            item[f"{frame}_last_closed_jst"] = jst(last[-1])
        out[chart["symbol"]] = item
    return out


def _span(bars, start, end):
    window = [b for b in bars if start <= b[0] < end]
    if not window:
        return None
    return {"high": max(b[2] for b in window), "low": min(b[3] for b in window), "close": window[-1][4],
            "bars_until": window[-1][0].isoformat()}


def hindsight(charts, at, alerts=()):
    """What each symbol did after a decision at `at`: price then, high/low/close over each HINDSIGHT window
    (M5, H1 where M5 no longer reaches), the usual H1 range before it, and whether each watched level was reached."""
    out = []
    for chart in charts:
        frame_bars = _closed_bars(chart, "M5")
        if not frame_bars or frame_bars[0][0] > at - timedelta(minutes=5):
            frame_bars = _closed_bars(chart, "H1")
        before = [b for b in frame_bars if b[0] < at]
        if not before:
            continue
        price = before[-1][4]
        h1 = [b for b in _closed_bars(chart, "H1") if b[0] < at][-24:]
        item = {"symbol": chart["symbol"], "price_at_decision": price,
                "usual_h1_range": round(sorted(b[2] - b[3] for b in h1)[len(h1) // 2], 6) if h1 else None}
        for length in HINDSIGHT:
            span = _span(frame_bars, at, at + length)
            if span:
                span.update(up_from_price=round(span["high"] - price, 6), down_from_price=round(price - span["low"], 6))
            item[f"next_{int(length.total_seconds() // 3600)}h"] = span
        watched = []
        for alert in alerts:
            if alert.get("symbol") != chart["symbol"]:
                continue
            level, below = alert.get("price"), alert.get("direction") == "below"
            touch = next((b for b in frame_bars if at <= b[0] < at + HINDSIGHT[-1]
                          and ((below and b[3] <= level) or (not below and b[2] >= level))), None)
            entry = {"direction": alert.get("direction"), "price": level, "reached": touch is not None}
            if touch:
                entry["reached_at"] = touch[0].isoformat()
                entry["next_4h_after_touch"] = _span(frame_bars, touch[0], touch[0] + HINDSIGHT[0])
            watched.append(entry)
        if watched:
            item["watched_levels"] = watched
        out.append(item)
    return out


def decision_rows(db, trader, now, reviewed):
    """The trader's finished calls not yet reviewed whose hindsight window has passed, oldest first."""
    cutoff = (now - HINDSIGHT[-1]).isoformat()
    rows = db.execute("SELECT id, called_at, reasons, reply, applied FROM ai_calls WHERE trader=? AND status='ok' "
                      "AND called_at<=? ORDER BY called_at", (trader.name, cutoff)).fetchall()
    return [row for row in rows if "CALL:" + row[0] not in reviewed]


def decision_material(rows, charts):
    """One entry per decision: why it was called, what it said and did, and what the price did afterwards."""
    out = []
    for call_id, called_at, reasons, reply_text, applied_text in rows:
        reply = json.loads(reply_text or "{}")
        applied = json.loads(applied_text or "{}")
        at = as_time(called_at)
        out.append({
            "id": "CALL:" + call_id,
            "at": called_at,
            "at_jst": at.astimezone(JST).strftime("%m/%d %H:%M"),
            "woke_for": [r.get("type") for r in json.loads(reasons or "[]")],
            "summary": str(reply.get("summary", ""))[:600],
            "memo": str(reply.get("memo", ""))[:600],
            "orders": [{k: o.get(k) for k in ("symbol", "side", "entry", "price", "sl", "tp", "timeframe", "reason")}
                       for o in (reply.get("orders") or [])],
            "orders_result": [{k: o.get(k) for k in ("id", "symbol", "status", "error") if k in o}
                              for o in (applied.get("orders") or []) if isinstance(o, dict)],
            "cancels": reply.get("cancels") or [],
            "watching": [{k: a.get(k) for k in ("symbol", "direction", "price", "note")}
                         for a in (reply.get("priceAlerts") or [])],
            "afterwards": hindsight(charts, at, reply.get("priceAlerts") or []),
        })
    return out


def _whatif_material(item):
    """A finished what-if for the reviewer, without the long texts."""
    keep = {k: item[k] for k in ("id", "origin", "symbol", "side", "entry", "price", "sl", "tp", "timeframe", "status",
                                 "outcome", "r", "exit_reason", "filled_at", "exit_at", "nearest", "repeats",
                                 "used_rules", "weight")}
    call = item["call_id"] or ""
    return {**keep, "decision": call if call.startswith("MOVE:") else "CALL:" + call, "placed_at": item["placed_at"],
            "reason": (item["reason"] or "")[:300],
            ("lesson" if item["origin"] == "missed" else "why_not"): (item["why_not"] or "")[:300]}


def review_whatifs(db, trader, now, charts, exp_path, reviewed, since, shown):
    """What-if results not reviewed yet, some earlier ones to compare with, and the big moves since the last review."""
    config = load_config()
    store = ReadOnlyEventStore(config.database)
    targets = {t["symbol"]: t for t in config.targets}
    cache = {}

    def bars_of(symbol):
        if symbol not in cache:
            cache[symbol] = recent_bars(store, targets[symbol], count=WHATIF_BARS) if symbol in targets else []
        return cache[symbol]

    finished = whatif.rows_of(trader.name, exp_path, finished=True)
    waiting = [i for i in finished if i["id"] not in reviewed]
    new = sorted(waiting, key=lambda i: not i["weight"])[:REVIEW_MAX_WHATIFS]  # the ones that count first
    earlier = [i for i in finished if i["id"] in reviewed and i["weight"]][-REVIEW_EARLIER:]
    calls = [(r["id"], as_time(r["called_at"]), str(json.loads(r["reply"] or "{}").get("summary", ""))[:200])
             for r in db.execute("SELECT id,called_at,reply FROM ai_calls WHERE trader=? AND status='ok' ORDER BY called_at",
                                 (trader.name,))]
    trades = [dict(r) for r in db.execute("SELECT id,symbol,side,entry_time,exit_time,r FROM trades WHERE account=?",
                                          (trader.account,))]
    # A move is shown once its decisions are old enough to be reviewed too.
    moves = whatif.move_material(charts, lambda chart: bars_of(chart["symbol"]), shown, since,
                                 now - HINDSIGHT[-1], calls, trades)
    return new, earlier, moves, bars_of


def maybe_review(db, now, path=None, exp_path=None, trader=TRADERS["claude"]):
    """Review once REVIEW_EVERY of the trader's finished records (own trades + practice) are unreviewed by it,
    or once records + DECISION_POINT x unreviewed decisions reach REVIEW_POINTS.

    Not part of the trading call budget."""
    state = load_state(db, trader)
    evidence = experience.trade_evidence(limit=2000, path=exp_path, owner=trader.name)
    reviewed = reviewed_ids(db, trader)
    new = sorted((e for e in evidence if e["id"] not in reviewed), key=lambda e: (e["entry_time"], e["id"]))
    decisions = decision_rows(db, trader, now, reviewed)
    points = len(new) + DECISION_POINT * len(decisions)
    waiting_ifs = sum(i["id"] not in reviewed for i in whatif.rows_of(trader.name, exp_path, finished=True))
    result = {"unreviewed": len(new), "decisions": len(decisions), "points": points, "whatifs": waiting_ifs,
              "every": REVIEW_EVERY, "points_needed": REVIEW_POINTS}
    if len(new) < REVIEW_EVERY and points < REVIEW_POINTS and waiting_ifs < REVIEW_MAX_WHATIFS:
        return result
    retry = as_time(state.get("review_retry_after"))
    if retry is not None and now < retry:
        return {**result, "blocked": "retry_wait"}
    lock = REVIEW_LOCKS[trader.name]
    if not lock.acquire(blocking=False):
        return {**result, "blocked": "review_running"}
    try:
        new = new[:REVIEW_MAX_RECORDS]  # oldest first; the rest waits for the next review
        decisions = decisions[:REVIEW_MAX_DECISIONS]
        data = latest_market_data(for_analysis=True)
        charts = [c for c in data["charts"] if c["symbol"] in SYMBOLS]
        decision_items = decision_material(decisions, charts)
        earlier = [e for e in evidence if e["id"] in reviewed][:REVIEW_EARLIER]
        first_decision = as_time(decision_items[0]["at"]) if decision_items else now - timedelta(days=2)
        moves_since = as_time(state.get("moves_since")) or first_decision
        shown = [m for m in state.get("moves_shown") or [] if as_time(m["end"]) > now - MOVES_KEPT]
        try:
            ifs, earlier_ifs, moves, bars_of = review_whatifs(db, trader, now, charts, exp_path, reviewed,
                                                                moves_since, shown)
        except (OSError, sqlite3.Error, ValueError, TypeError, KeyError):
            ifs, earlier_ifs, moves, bars_of = [], [], [], None  # the plain review still runs
        review_id = ("rv-" if trader.name == "claude" else "rvcx-") + now.strftime("%Y%m%dT%H%M%SZ")
        material = {
            "reviewId": review_id,
            "trader": {"name": trader.label, "account": trader.account},
            "newRecords": new,
            "decisions": decision_items,
            "decisionStats": {
                "calls": len(decision_items),
                "with_orders": sum(1 for d in decision_items if d["orders"]),
                "from": decision_items[0]["at"] if decision_items else None,
                "to": decision_items[-1]["at"] if decision_items else None,
            },
            "whatIf": [_whatif_material(i) for i in ifs],
            "earlierWhatIf": [_whatif_material(i) for i in earlier_ifs],
            "whatIfTotals": whatif.totals(whatif.rows_of(trader.name, exp_path)),
            "bigMoves": moves,
            "earlierRecords": earlier,
            "rules": experience.rules_for_review(path=exp_path, owner=trader.name),
            "previousNotes": state.get("review_notes", ""),
            "accounts": {name: {k: v for k, v in summary.items() if k in ("trades", "wins", "win_rate", "total_r", "max_drawdown_r")}
                         for name, summary in account.summary(path)["accounts"].items()},
        }
        db.execute("INSERT INTO ai_reviews(id,started_at,status,records,trader) VALUES(?,?,'running',?,?)",
                   (review_id, now.isoformat(), json.dumps([e["id"] for e in new] + [d["id"] for d in decision_items]
                                                        + [i["id"] for i in ifs] + [m["id"] for m in moves]),
                    trader.name))
        db.commit()
        try:
            reply = _runner({"material": material, "trader": trader.name}, "/ai-review")
        except TickError as error:
            state = load_state(db, trader)
            state["review_retry_after"] = (now + RETRY_AFTER).isoformat()
            save_state(db, state, trader)
            db.execute("UPDATE ai_reviews SET status='failed', finished_at=?, error=? WHERE id=?",
                       (_now().isoformat(), error.error, review_id))
            db.commit()
            return {**result, "error": error.error}
        output = {k: [item for item in (reply.get(k) or [])[:20] if isinstance(item, dict)]
                  for k in ("newRules", "updates", "retire")}
        applied = experience.apply_review({"records": new + earlier, "forecasts": [],
                                           "decisions": [d["id"] for d in decision_items]}, output,
                                          engine=reply.get("engine"), path=exp_path, owner=trader.name)
        if moves:
            applied["missed"] = whatif.apply_missed(reply.get("missedPlans"), moves, review_id, trader.name, bars_of,
                                                    whatif.call_spreads(db), now, exp_path)
            applied["added"] = applied["added"] + [m["rule"] for m in applied["missed"] if m.get("rule")]
        shown += [{k: move[k] for k in ("symbol", "direction", "start", "end")} for move in moves]
        state = load_state(db, trader)
        state.update({"review_notes": str(reply.get("notes", ""))[:2000], "review_retry_after": None,
                      "moves_since": moves_since.isoformat(), "moves_shown": shown})
        save_state(db, state, trader)
        db.executemany("INSERT OR IGNORE INTO ai_review_marks(trader,record_id,review_id) VALUES(?,?,?)",
                       [(trader.name, e["id"], review_id) for e in new]
                       + [(trader.name, d["id"], review_id) for d in decision_items]
                       + [(trader.name, i["id"], review_id) for i in ifs])
        db.execute("UPDATE ai_reviews SET status='ok', finished_at=?, reply=?, applied=?, engine=? WHERE id=?",
                   (_now().isoformat(), json.dumps(reply, ensure_ascii=False), json.dumps(applied, ensure_ascii=False),
                    reply.get("engine"), review_id))
        db.commit()
        return {**result, "reviewed": len(new), "reviewed_decisions": len(decision_items),
                "reviewed_whatifs": len(ifs), "big_moves": len(moves), "id": review_id,
                "applied": applied}
    finally:
        lock.release()


def meeting_rules(db, trader):
    """What this trader settled on in the Saturday meetings (workflow_meeting): on trial or kept."""
    return [dict(r) for r in db.execute("SELECT id, text, status, adopted_at FROM ai_meeting_rules WHERE trader=? "
                                        "AND status IN ('trial','kept') ORDER BY adopted_at", (trader.name,))]


def rule_test(db, trader):
    """The change from the meeting that is being compared (workflow_compare), or None."""
    row = db.execute("SELECT * FROM ai_meeting_rules WHERE trader=? AND status IN ('compare','trial')", (trader.name,)).fetchone()
    if row is None:
        return None
    replaced = db.execute("SELECT text FROM ai_meeting_rules WHERE id=?", (row["replaces"],)).fetchone() if row["replaces"] else None
    return {"id": row["id"], "mode": row["status"], "text": row["text"], "replacesText": replaced["text"] if replaced else ""}


def keep_rule_tests(db, reply, rule, call_id, applied, ready, now, trader, prices, exp_path=None):
    """Write down the scenes of the rule under comparison. Never stops the trading."""
    if rule is None:
        return []
    try:
        busy = {r[0] for r in db.execute(
            "SELECT symbol FROM orders WHERE account=? AND status='pending' UNION "
            "SELECT symbol FROM trades WHERE account=? AND status='open'", (trader.account, trader.account))}
        quotes = broker.quotes(broker.read_report(), SYMBOLS) if broker.enabled(db, trader.account) else {}
        return compare.save(reply.get("ruleTests"), rule, trader.name, call_id, now, applied, ready, busy, quotes, prices, exp_path)
    except (OSError, sqlite3.Error, ValueError, TypeError, KeyError) as error:
        return [{"accepted": False, "reason": type(error).__name__}]


def keep_skip_plans(db, reply, call_id, ready, now, rules, trader, prices, exp_path=None):
    """Write down the orders the trader would have placed on the symbols it skipped. Never stops the trading."""
    try:
        busy = {r[0] for r in db.execute(
            "SELECT symbol FROM orders WHERE account=? AND status='pending' UNION "
            "SELECT symbol FROM trades WHERE account=? AND status='open'", (trader.account, trader.account))}
        quotes = broker.quotes(broker.read_report(), SYMBOLS) if broker.enabled(db, trader.account) else {}
        return whatif.save_plans(reply.get("skipPlans"), trader.name, call_id, now, ready, busy, quotes, prices,
                                 {r["id"] for r in rules}, exp_path)
    except (OSError, sqlite3.Error, ValueError, TypeError, KeyError) as error:
        return [{"accepted": False, "reason": type(error).__name__}]


def call_ai(db, state, reasons, now, exp_path=None, trader=TRADERS["claude"]):
    """Build the input, ask the runner, apply the reply. Returns the stored call row as a dict."""
    data = latest_market_data(for_analysis=True)
    charts = [_trim_chart(c) for c in data["charts"] if c["symbol"] in SYMBOLS]
    ready = [c["symbol"] for c in charts if c["freshness"] == "ready" and c["bars"].get("M5")]
    if not ready:
        return None
    prices = {c["symbol"]: _price_now(c) for c in charts}
    direction = latest_direction(trader)
    rules = experience.rules_for_trade(set(SYMBOLS), path=exp_path, owner=trader.name)
    testing = rule_test(db, trader)
    call_id = trader.call_prefix + now.strftime("%Y%m%dT%H%M%SZ")
    # What the trader is told about now. Anything that moves while it thinks (a fill or a close found by another
    # tick) stays "new" and wakes it next time (until 2026-12-06 the snapshot was taken after the call).
    known_at_start = snapshot(db, trader)
    last = db.execute("SELECT * FROM ai_calls WHERE status='ok' AND trader=? ORDER BY called_at DESC LIMIT 1",
                      (trader.name,)).fetchone()
    previous = None
    if last:
        reply = json.loads(last["reply"] or "{}")
        previous = {"id": last["id"], "at": last["called_at"], "summary": reply.get("summary", ""),
                    "applied": json.loads(last["applied"] or "{}")}
    context = {
        "callId": call_id,
        "trader": {"name": trader.label, "account": trader.account},
        "now": {"utc": now.isoformat(), "jst": now.astimezone(JST).isoformat()},
        "reasons": reasons,
        "readySymbols": ready,
        "prices": prices,
        "measures": measures(charts),
        "latestDirection": direction,
        "account": account_view(db, prices, trader),
        "memo": state.get("memo", ""),
        "previousCall": previous,
        "watching": {"wakeAt": state.get("wake_at"), "priceAlerts": state.get("alerts", [])},
        "practiceExamples": practice_examples(db),
        "experienceRules": rules,
        "meetingRules": meeting_rules(db, trader),
        "ruleTest": testing,
        "execution": _execution(db, trader, now),
        "limits": {
            # Only the virtual account waits for the next M5 bar; a demo order is live as soon as it is placed.
            **({} if broker.enabled(db, trader.account) else {"ordersStartAt": _ceil5(now).isoformat()}),
            "orderLifetimeHours": 6,
            "weekendClose": account.weekend_cutoff(now).isoformat(),
            "quietHoursJst": "%02d:00-%02d:00" % QUIET_HOURS_JST,
            "callsLeftToday": DAILY_CALLS - calls_today(db, now, trader) - 1,
            "wakeMinutes": list(WAKE_MINUTES), "maxOrders": MAX_ORDERS, "maxPriceAlerts": MAX_ALERTS,
        },
    }
    summary_input = {k: v for k, v in context.items() if k != "practiceExamples"}
    summary_input["practiceExamples"] = len(context["practiceExamples"])
    db.execute("INSERT INTO ai_calls(id,called_at,status,reasons,input,trader) VALUES(?,?,'running',?,?,?)",
               (call_id, now.isoformat(), json.dumps(reasons, ensure_ascii=False),
                json.dumps(summary_input, ensure_ascii=False), trader.name))
    db.commit()
    market = {"read_at": data["read_at"], "charts": charts}
    try:
        reply = _runner({"callId": call_id, "trader": trader.name, "context": context, "marketContext": market})
    except TickError as error:
        state["retry_after"] = (now + RETRY_AFTER).isoformat()
        save_state(db, state, trader)
        db.execute("UPDATE ai_calls SET status='failed', finished_at=?, error=? WHERE id=?",
                   (_now().isoformat(), error.error, call_id))
        db.commit()
        raise
    finished = _now()
    with account.LOCK:
        applied = apply_reply(db, reply, call_id, ready, finished,
                              {r["id"] for r in rules if r["status"] == "active"}, trader, prices)
        applied["skipPlans"] = keep_skip_plans(db, reply, call_id, ready, finished, rules, trader, prices, exp_path)
        applied["ruleTests"] = keep_rule_tests(db, reply, testing, call_id, applied, ready, finished, trader, prices, exp_path)
        state.update({"wake_at": applied["wake_at"], "alerts": applied["alerts"],
                      "memo": str(reply.get("memo", ""))[:2000], "direction_slot": direction and direction["slot"],
                      "last_call_at": now.isoformat(), "last_call_id": call_id, "retry_after": None})
        # Only this call's own new orders join what it knows (as placed or rejected now); their later fills do wake it.
        own = {"o:" + r["id"]: r["status"] for r in db.execute(
            "SELECT id,status FROM orders WHERE account=? AND source_ref=?", (trader.account, call_id))}
        state["known"] = {**known_at_start, **own}
        save_state(db, state, trader)
        db.execute("UPDATE ai_calls SET status='ok', finished_at=?, reply=?, applied=?, engine=? WHERE id=?",
                   (finished.isoformat(), json.dumps(reply, ensure_ascii=False), json.dumps(applied, ensure_ascii=False),
                    reply.get("engine"), call_id))
        db.commit()
    return {"id": call_id, "summary": reply.get("summary", ""), "applied": applied, "engine": reply.get("engine")}


def _trader_tick(trader, path, now, exp_path, store, targets):
    """One trader's part of the tick (own thread, own DB connection): wake reasons, limits, call, review."""
    with closing(connection(path)) as db:
        state = load_state(db, trader)
        reasons = wake_reasons(db, state, store, targets, now, trader)
        result = {"reasons": [r["type"] for r in reasons], "called": False}
        if reasons:
            blocked = blocked_by(db, state, now, trader)
            if not blocked and quiet_hours(now) and not any(urgent(r) for r in reasons):
                blocked = "quiet_hours"
            lock = CALL_LOCKS[trader.name]
            if not blocked and not lock.acquire(blocking=False):
                blocked = "call_running"
            if blocked:
                result["blocked"] = blocked
            else:
                try:
                    call = call_ai(db, state, reasons, now, exp_path, trader)
                except TickError as error:
                    result["error"] = error.error  # recorded on the call; the other trader goes on
                    call = False
                finally:
                    lock.release()
                if call is None:
                    result["blocked"] = "market_not_ready"
                elif call:
                    result.update(called=True, call=call)
        try:
            result["review"] = maybe_review(db, now, path, exp_path, trader)
        except (OSError, sqlite3.Error, ValueError, TypeError, KeyError) as error:
            result["review"] = {"error": type(error).__name__}  # the review must not stop the trading
        return result


def tick(path=None, now=None, exp_path=None):
    now = now or _now()
    config = load_config()
    store = ReadOnlyEventStore(config.database)
    targets = {t["symbol"]: t for t in config.targets if t["symbol"] in SYMBOLS}
    tracked = account.track(path=path, store=store, now=now, accounts=tuple(t.account for t in TRADERS.values()),
                            import_user=False)
    with account.LOCK, closing(connection(path)) as db:
        # The demo account's orders (workflow_broker); a missing EA report only means nothing moves this time.
        try:
            moved = broker.reconcile(db, now)
        except (OSError, sqlite3.Error, ValueError, TypeError, KeyError) as error:
            moved = {"error": type(error).__name__}
        tracked["broker"] = moved
        for key in ("filled", "expired", "rejected", "closed"):
            tracked[key] = tracked.get(key, 0) + (moved.get(key) or 0)
    with closing(connection(path)) as db:
        try:
            synced = sync_experience(db, exp_path)
        except (OSError, sqlite3.Error, ValueError, TypeError, KeyError) as error:
            synced = {"error": type(error).__name__}  # memory sync must not stop the trading
        try:
            def bars(symbol, frame="M5"):
                return recent_bars(store, targets[symbol], frame, WHATIF_BARS) if symbol in targets else []

            followed = whatif.keep_orders(db, TRADERS.values(), now, exp_path)
            followed = {"added": followed, "finished": whatif.evaluate(bars, now, exp_path, lambda symbol: bars(symbol, "M1")),
                        "scenes": compare.evaluate(bars, now, exp_path, lambda symbol: bars(symbol, "M1"))}
        except (OSError, sqlite3.Error, ValueError, TypeError, KeyError) as error:
            followed = {"error": type(error).__name__}  # the what-ifs must not stop the trading
        try:
            kept = keep_directions(db, now)
        except (OSError, sqlite3.Error, ValueError, TypeError):
            kept = 0  # the page's forecast arrows must not stop the trading
    with ThreadPoolExecutor(max_workers=len(TRADERS)) as pool:
        futures = {name: pool.submit(_trader_tick, trader, path, now, exp_path, store, targets)
                   for name, trader in TRADERS.items()}
        traders = {}
        for name, future in futures.items():
            try:
                traders[name] = future.result()
            except (OSError, sqlite3.Error, ValueError, TypeError, KeyError) as error:
                traders[name] = {"error": type(error).__name__, "called": False, "review": {}}
    result = {"at": now.isoformat(), "tracked": tracked, "experience": synced, "whatif": followed, "directions_kept": kept,
              "traders": traders, "called": any(t.get("called") for t in traders.values())}
    # Tells n8n to save this week's page (view_file) again: something happened, or the daily refresh (weekdays,
    # the 7:06 JST tick) that brings the candles and the open R up to date on quiet days, or the week's last
    # save (Saturday 5:06, after the weekend close) that keeps Friday's candles in the finished week's file.
    moved = any(tracked.get(k) for k in ("filled", "expired", "rejected", "closed"))
    synced_any = isinstance(synced, dict) and (synced.get("added") or synced.get("closed"))
    reviewed = any((t.get("review") or {}).get("reviewed") for t in traders.values())
    jst = now.astimezone(JST)
    daily = jst.minute < 10 and ((jst.weekday() < 5 and jst.hour == 7) or (jst.weekday() == 5 and jst.hour == 5))
    result["view_changed"] = bool(result["called"] or reviewed or moved or synced_any or kept or daily
                                  or followed.get("finished"))
    result["view_file"] = week_file(week_of(now))
    return result


USAGE_FIELDS = ("input_tokens", "cached_input_tokens", "output_tokens", "reasoning_output_tokens", "cost_usd")


def usage_between(db, trader, start, end):
    """Token use of one AI between two moments: its trading calls, its reviews and its direction forecasts.

    "requests" counts every attempt; "measured" only those that reported their use (the runner reports it
    since 2026-12-05; failed attempts report nothing). cost_usd is Claude's API-price estimate (Codex: 0)."""
    total = {"requests": 0, "measured": 0, **{key: 0 for key in USAGE_FIELDS}}
    lo, hi = start.astimezone(timezone.utc).isoformat(), end.astimezone(timezone.utc).isoformat()
    rows = [("call", r[0]) for r in db.execute(
        "SELECT reply FROM ai_calls WHERE trader=? AND called_at>=? AND called_at<?", (trader.name, lo, hi))]
    rows += [("review", r[0]) for r in db.execute(
        "SELECT reply FROM ai_reviews WHERE trader=? AND started_at>=? AND started_at<?", (trader.name, lo, hi))]
    rows += [("direction", json.dumps({"usage": json.loads(r[0])})) for r in db.execute(
        "SELECT usage FROM ai_direction_usage WHERE trader=? AND slot>=? AND slot<?",
        (trader.name, lo[:19], hi[:19]))]
    kinds = {}
    for kind, raw in rows:
        total["requests"] += 1
        kinds[kind] = kinds.get(kind, 0) + 1
        try:
            usage = (json.loads(raw) if raw else {}).get("usage")
        except ValueError:
            usage = None
        if not isinstance(usage, dict):
            continue
        total["measured"] += 1
        for key in USAGE_FIELDS:
            total[key] += float(usage.get(key) or 0)
    for key in USAGE_FIELDS[:-1]:
        total[key] = int(total[key])
    total["cost_usd"] = round(total["cost_usd"], 4)
    return {**total, "by_kind": kinds}


def usage_report(db, trader, now=None):
    """Today (JST) and this JST week (Monday 0:00 onward)."""
    now = now or _now()
    day = now.astimezone(JST).replace(hour=0, minute=0, second=0, microsecond=0)
    monday = datetime.combine(week_of(now), datetime.min.time(), JST)
    return {"today": usage_between(db, trader, day, now + timedelta(seconds=1)),
            "week": usage_between(db, trader, monday, now + timedelta(seconds=1))}


def status(path=None, limit=20, exp_path=None):
    """Per trader: state, recent calls, today's count, the account summary, reviews and rules."""
    summary = account.summary(path)["accounts"]
    traders = {}
    with closing(connection(path)) as db:
        for name, trader in TRADERS.items():
            state = load_state(db, trader)
            state.pop("known", None)
            calls = []
            for row in db.execute("SELECT * FROM ai_calls WHERE trader=? ORDER BY called_at DESC LIMIT ?", (name, limit)):
                reply = json.loads(row["reply"] or "{}")
                calls.append({"id": row["id"], "called_at": row["called_at"], "finished_at": row["finished_at"],
                              "status": row["status"], "error": row["error"], "engine": row["engine"],
                              "reasons": [r.get("type") for r in json.loads(row["reasons"])],
                              "summary": reply.get("summary"), "applied": json.loads(row["applied"] or "null")})
            reviews = [{"id": r["id"], "started_at": r["started_at"], "status": r["status"], "error": r["error"],
                        "engine": r["engine"], "records": len(json.loads(r["records"])),
                        "notes": json.loads(r["reply"] or "{}").get("notes"), "applied": json.loads(r["applied"] or "null")}
                       for r in db.execute("SELECT * FROM ai_reviews WHERE trader=? ORDER BY started_at DESC LIMIT 5", (name,))]
            traders[name] = {"account": trader.account, "state": state, "calls_today": calls_today(db, _now(), trader),
                             "usage": usage_report(db, trader),
                             "calls": calls, "summary": summary[trader.account], "reviews": reviews,
                             "rules": experience.rules_for_review(path=exp_path, owner=name),
                             "whatif": whatif.totals(whatif.rows_of(name, exp_path))}
        demo = broker.overview(db)
    return {"daily_limit": DAILY_CALLS, "traders": traders, "broker": demo}
