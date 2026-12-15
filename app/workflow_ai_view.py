"""The AI trade page: one self-contained HTML file per JST week with its data embedded.

Like FX-Review, the file is named after the week's Monday-Friday (FX-AiTrade-2026-1130-1204.HTML), is
overwritten during the week and a new one starts when the week changes (Saturday and Sunday belong to the week
that just ended). GET /ai-trade/html renders this week's page from the template /app/templates/FX-AiTrade.HTML:
account results (ai / practice / user) with their R curves, the ai account's orders and trades, every Claude
call (reasons, summary, memo, what was applied), the six-hour direction forecasts (ai_directions), the
experience rules with the trades that used them, the reviews, and candles (M5/M15/H1/H4) for the traded symbols. The week's records only; account totals are
cumulative with the week's own count and R. n8n saves it to shared/log when something changed.
No AI is involved: the page shows what was recorded.
"""
import json
import sqlite3
from contextlib import closing
from datetime import datetime, timedelta, timezone
from pathlib import Path

from fx_analyzer_mcp.bridge import load_config
from market_data import ReadOnlyEventStore
from workflow_memory import as_time, valid_price
import workflow_account as account
import workflow_ai_trade as ai
import workflow_experience as experience
import workflow_whatif as whatif

TEMPLATE = Path("/app/templates/FX-AiTrade.HTML")
PLACEHOLDER = "__FX_AI_DATA__"
FRAMES = {"M5": 1500, "M15": 500, "H1": 300, "H4": 200}
MAX_PRACTICE = 300
JST = timezone(timedelta(hours=9))


def _ms(value):
    moment = as_time(value)
    return int(moment.timestamp() * 1000) if moment else None


def _bars(store, target):
    context = store.analysis_context(target["source_id"], target["chart_id"], target["symbol"], FRAMES)
    series = {}
    for frame in FRAMES:
        rows = []
        for bar in context.get("bars", {}).get(frame, []):
            opened = _ms(bar.get("open_time"))
            values = [bar.get(k) for k in ("open", "high", "low", "close")]
            if opened is None or not all(valid_price(v) for v in values):
                continue
            smas = [bar.get(k) if valid_price(bar.get(k)) else None for k in ("sma21", "sma75")]
            rows.append([opened, *values, *smas, bar.get("is_closed") is True])
        rows.sort(key=lambda r: r[0])
        series[frame] = rows
    return series


def _curve(db, name):
    total, curve = 0.0, []
    for row in db.execute("""SELECT exit_time, r FROM trades WHERE account=? AND status='closed' AND r IS NOT NULL
                             ORDER BY exit_time""", (name,)):
        total += row["r"]
        curve.append([_ms(row["exit_time"]), round(total, 3)])
    return curve


week_of, week_file = ai.week_of, ai.week_file


def view_data(path=None, exp_path=None, monday=None):
    """Everything for the page of one JST week (default: this week).

    The week's calls, orders, trades, practice records, forecasts and reviews; the account totals stay cumulative
    (with the week's own count and R), and the rules are their current state."""
    now = ai._now()
    monday = monday or week_of(now)
    start = datetime.combine(monday, datetime.min.time(), JST).astimezone(timezone.utc)
    finish = start + timedelta(days=7)

    def in_week(value):
        moment = as_time(value)
        return moment is not None and start <= moment < finish

    config = load_config()
    store = ReadOnlyEventStore(config.database)
    targets = {t["symbol"]: t for t in config.targets if t["symbol"] in ai.SYMBOLS}
    summary = account.summary(path)["accounts"]
    with closing(ai.connection(path)) as db:
        accounts = {}
        for name in ("ai", "codex", "practice", "user"):
            s = summary[name]
            accounts[name] = {k: s[k] for k in ("trades", "wins", "losses", "win_rate", "total_r", "avg_r", "max_drawdown_r")}
            accounts[name]["curve"] = _curve(db, name)
            week = [p for p in accounts[name]["curve"] if start.timestamp() * 1000 <= p[0] < finish.timestamp() * 1000]
            before = [p for p in accounts[name]["curve"] if p[0] < start.timestamp() * 1000]
            accounts[name]["week_trades"] = len(week)
            accounts[name]["week_r"] = round(week[-1][1] - (before[-1][1] if before else 0.0), 3) if week else 0.0
        meta = {r["order_id"]: json.loads(r["used_rules"] or "[]") for r in db.execute("SELECT * FROM ai_order_meta")}
        practice = [dict(r) for r in db.execute(
            """SELECT id,account,symbol,side,entry_time,entry_price,sl,tp,exit_time,exit_price,exit_reason,r,
                      json_extract(detail,'$.timeframe') AS timeframe, json_extract(detail,'$.rationale') AS rationale
               FROM trades WHERE account IN ('practice','user') AND status='closed' ORDER BY exit_time DESC""")
                    if in_week(r["exit_time"])][:MAX_PRACTICE]
        first_call = db.execute("SELECT MIN(called_at) FROM ai_calls").fetchone()[0]
        traders = {}
        for name, trader in ai.TRADERS.items():
            state = ai.load_state(db, trader)
            state.pop("known", None)
            orders = [{**dict(r), "used_rules": meta.get(r["id"], [])} for r in db.execute(
                """SELECT id,symbol,side,price,sl,tp,placed_at,expires_at,status,reject_reason,filled_at,rationale,source_ref
                   FROM orders WHERE account=? ORDER BY placed_at""", (trader.account,)) if in_week(r["placed_at"])]
            trades = [{**dict(r), "used_rules": meta.get(r["id"], [])} for r in db.execute(
                """SELECT t.id,t.symbol,t.side,t.entry_time,t.entry_price,t.sl,t.tp,t.status,t.exit_time,t.exit_price,
                          t.exit_reason,t.r,o.rationale FROM trades t LEFT JOIN orders o ON o.id=t.id
                   WHERE t.account=? ORDER BY t.entry_time""", (trader.account,))
                      if in_week(r["entry_time"]) or in_week(r["exit_time"])]
            calls = []
            for row in db.execute("SELECT * FROM ai_calls WHERE trader=? ORDER BY called_at DESC", (name,)):
                if not in_week(row["called_at"]):
                    continue
                reply = json.loads(row["reply"] or "{}")
                calls.append({"id": row["id"], "called_at": row["called_at"], "finished_at": row["finished_at"],
                              "status": row["status"], "error": row["error"], "engine": row["engine"],
                              "reasons": json.loads(row["reasons"]), "summary": reply.get("summary", ""),
                              "memo": reply.get("memo", ""), "orders": reply.get("orders", []),
                              "cancels": reply.get("cancels", []), "applied": json.loads(row["applied"] or "null")})
            reviews = [{"id": r["id"], "started_at": r["started_at"], "status": r["status"], "error": r["error"],
                        "engine": r["engine"], "records": json.loads(r["records"]),
                        "notes": json.loads(r["reply"] or "{}").get("notes", ""),
                        "applied": json.loads(r["applied"] or "null")}
                       for r in db.execute("SELECT * FROM ai_reviews WHERE trader=? ORDER BY started_at DESC", (name,))
                       if in_week(r["started_at"])]
            reviewed = ai.reviewed_ids(db, trader)
            pending = sum(1 for e in experience.trade_evidence(limit=2000, path=exp_path, owner=name)
                          if e["id"] not in reviewed)
            pending_decisions = len(ai.decision_rows(db, trader, now, reviewed))
            # Token use: today and this week for the current week's page, the whole week for an earlier one.
            if monday == week_of(now):
                usage = ai.usage_report(db, trader, now)
            else:
                usage = {"week": ai.usage_between(db, trader, start, start + timedelta(days=7))}
            traders[name] = {"label": trader.label, "account": trader.account, "state": state, "usage": usage,
                             "calls_today": ai.calls_today(db, now, trader), "review_pending": pending,
                             "review_decisions": pending_decisions,
                             "review_points": pending + ai.DECISION_POINT * pending_decisions,
                             "orders": orders, "trades": trades, "calls": calls, "reviews": reviews}
        try:
            ai.keep_directions(db, now)
        except (OSError, ValueError, TypeError, sqlite3.Error):
            pass  # the run files are only a source of new slots; the page still shows the kept ones
        # Each trader's own six-hour forecasts (Claude's also stay in "directions" for older pages).
        for name in traders:
            traders[name]["directions"] = [
                {"slot": r["slot"], "summary": r["summary"], "engine": r["engine"],
                 "directions": json.loads(r["directions"])}
                for r in db.execute("SELECT * FROM ai_trader_directions WHERE trader=? ORDER BY slot DESC", (name,))
                if in_week(r["slot"])]
        directions = traders["claude"]["directions"]
    with closing(experience.connection(exp_path)) as exp:
        rule_uses = {}
        for row in exp.execute("SELECT rule_id, record_id, outcome FROM rule_uses"):
            rule_uses.setdefault(row["rule_id"], []).append({"record": row["record_id"], "outcome": row["outcome"]})
        supports = {r["id"]: json.loads(r["support_ids"]) for r in exp.execute("SELECT id, support_ids FROM rules")}
    for name, trader in ai.TRADERS.items():
        traders[name]["rules"] = [
            {**rule, "uses_detail": rule_uses.get(rule["id"], []), "support_ids": supports.get(rule["id"], [])}
            for rule in experience.rules_for_review(path=exp_path, owner=name)]
        # Orders not placed, replayed on the bars (workflow_whatif): never part of the account results.
        ifs = whatif.rows_of(name, exp_path)
        traders[name]["whatif"] = [i for i in reversed(ifs) if in_week(i["placed_at"])]
        traders[name]["whatif_totals"] = whatif.totals(ifs)
        # Experience record ids of this trader's trades (rules point at records; the page points at trades).
        traders[name]["record_prefix"] = trader.record_prefix
    previous = monday - timedelta(days=7)
    has_previous = first_call is not None and week_of(as_time(first_call)) <= previous
    return {
        "generated_at": now.isoformat(),
        "week": {"monday": str(monday), "friday": str(monday + timedelta(days=4)), "file": week_file(monday),
                 "previous_file": week_file(previous) if has_previous else None},
        "symbols": list(ai.SYMBOLS),
        "accounts": accounts,
        "limits": {"daily_calls": ai.DAILY_CALLS, "review_every": ai.REVIEW_EVERY, "review_points": ai.REVIEW_POINTS},
        "traders": traders,
        "practice": practice,
        "directions": directions,
        "bars": {symbol: _bars(store, target) for symbol, target in targets.items()},
    }


def render(path=None, exp_path=None, template=TEMPLATE, monday=None):
    data = json.dumps(view_data(path, exp_path, monday), ensure_ascii=False, separators=(",", ":"))
    data = data.replace("</", "<\\/").replace("<!--", "<\\!--")
    return template.read_text(encoding="utf-8").replace(PLACEHOLDER, data, 1).encode("utf-8")
