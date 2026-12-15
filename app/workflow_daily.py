"""Daily results of the two AI traders for Discord. User request 2026-12-11.

n8n calls POST /ai-trade/daily at 0:00 JST; it summarises the JST day that just ended (or {"day": "YYYY-MM-DD"}):
per trader the calls, orders, fills, the trades closed that day with R and money, the positions still open, and the
running total. "message" is empty when neither trader did anything that day (weekends), so nothing is sent.
"""
import json
from contextlib import closing
from datetime import date, datetime, timedelta, timezone

import workflow_ai_trade as ai
import workflow_broker as broker

JST = timezone(timedelta(hours=9))
WEEKDAYS = "月火水木金土日"
SIDES = {"buy": "買い", "sell": "売り"}
EXITS = {"tp": "利確", "sl": "損切り", "weekend": "週末決済", "duplicate": "重複決済", "manual": "手動"}


def _yen(value):
    return f"{value:+,.0f}円"


def _r(value):
    return f"{value:+.1f}R"


def trader_day(db, trader, start, end):
    """One trader's numbers for [start, end) (UTC datetimes)."""
    a, b = start.isoformat(), end.isoformat()
    calls = db.execute("SELECT COUNT(*) FROM ai_calls WHERE trader=? AND status='ok' AND called_at>=? AND called_at<?",
                       (trader.name, a, b)).fetchone()[0]
    orders = db.execute("SELECT COUNT(*) FROM orders WHERE account=? AND created>=? AND created<?",
                        (trader.account, a, b)).fetchone()[0]
    fills = db.execute("SELECT COUNT(*) FROM trades WHERE account=? AND entry_time>=? AND entry_time<?",
                       (trader.account, a, b)).fetchone()[0]
    closed = []
    for symbol, side, r, reason, detail in db.execute(
            "SELECT symbol, side, r, exit_reason, detail FROM trades WHERE account=? AND status='closed' "
            "AND exit_time>=? AND exit_time<? ORDER BY exit_time", (trader.account, a, b)):
        money = (json.loads(detail or "{}") or {}).get("money")
        closed.append({"symbol": symbol, "side": side, "r": r or 0.0, "exit": reason, "money": money})
    still_open = [{"symbol": s, "side": d, "entry": p} for s, d, p in db.execute(
        "SELECT symbol, side, entry_price FROM trades WHERE account=? AND status='open' ORDER BY entry_time",
        (trader.account,))]
    total = db.execute("SELECT COUNT(*), COALESCE(SUM(r),0), COALESCE(SUM(CASE WHEN r>0 THEN 1 ELSE 0 END),0) "
                       "FROM trades WHERE account=? AND status='closed' AND exit_time<?", (trader.account, b)).fetchone()
    # That AI's demo money at the end of the day (like broker.money, counting only trades closed before `end`).
    capital = float(broker.settings(db)["capital"].get(trader.account) or 0)
    money = None
    if capital:
        money = round(capital + sum((json.loads(row[0]) or {}).get("money") or 0 for row in db.execute(
            "SELECT detail FROM trades WHERE account=? AND status='closed' AND exit_time<? "
            "AND json_extract(detail,'$.broker')", (trader.account, b))), 2)
    return {"label": trader.label, "account": trader.account, "calls": calls, "orders": orders, "fills": fills,
            "closed": closed, "open": still_open,
            "day_r": round(sum(c["r"] for c in closed), 2),
            "day_money": round(sum(c["money"] or 0 for c in closed), 2) if any(c["money"] is not None for c in closed) else None,
            "wins": sum(1 for c in closed if c["r"] > 0), "losses": sum(1 for c in closed if c["r"] < 0),
            "total": {"trades": total[0], "r": round(total[1], 2), "wins": total[2]}, "money": money}


def _block(t):
    head = f"**{t['label']}**　"
    if t["closed"]:
        head += _r(t["day_r"]) + (f" / {_yen(t['day_money'])}" if t["day_money"] is not None else "")
        head += f"　{t['wins']}勝{t['losses']}敗"
    else:
        head += "決済なし"
    lines = [head, f"判断 {t['calls']}回・注文 {t['orders']}件・約定 {t['fills']}件"]
    if t["closed"]:
        lines.append("決済：" + "、".join(
            f"{c['symbol'].rstrip('#')} {SIDES.get(c['side'], c['side'])} {_r(c['r'])}（{EXITS.get(c['exit'], c['exit'] or '?')}）"
            for c in t["closed"]))
    if t["open"]:
        lines.append("保有中：" + "、".join(f"{o['symbol'].rstrip('#')} {SIDES.get(o['side'], o['side'])} {o['entry']}"
                                          for o in t["open"]))
    total = t["total"]
    rate = f"勝率 {total['wins'] / total['trades']:.0%}・" if total["trades"] else ""
    lines.append(f"通算：{total['trades']}戦 {rate}{_r(total['r'])}"
                 + (f"・資金 {t['money']:,.0f}円" if t["money"] else ""))
    return "\n".join(lines)


def daily(day=None, path=None, now=None):
    """Summary of the JST `day` (default: the day before now in JST, i.e. the day that just ended at 0:00)."""
    now = now or datetime.now(timezone.utc)
    if isinstance(day, str):
        day = date.fromisoformat(day)
    day = day or (now.astimezone(JST) - timedelta(hours=1)).date()
    start = datetime(day.year, day.month, day.day, tzinfo=JST).astimezone(timezone.utc)
    end = start + timedelta(days=1)
    with closing(ai.connection(path)) as db:
        broker.ensure(db)
        traders = [trader_day(db, trader, start, end) for trader in ai.TRADERS.values()]
    active = any(t["calls"] or t["orders"] or t["fills"] or t["closed"] for t in traders)
    message = ""
    if active:
        title = f"📊 {day:%m/%d}（{WEEKDAYS[day.weekday()]}）の成績"
        message = (title + "\n\n" + "\n\n".join(_block(t) for t in traders))[:1990]
    return {"day": day.isoformat(), "active": active, "traders": traders, "message": message}
