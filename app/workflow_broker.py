"""Demo-account execution of the AI traders' orders through the Sub-PC trading EA (FxAiTrader, MT4).

User decision 2026-12-06: the AIs' orders go to a real MT4 demo account (real spread, slippage and fills) instead
of the bar replay of workflow_account. Both AIs share one demo account; the MT4 magic number tells them apart
(Claude 2601, Codex 2602) and every order's comment is its server order id (e.g. "ai-20261206T010203Z-1").

The results go into the same tables as before (orders / trades, accounts "ai" and "codex"), so the wake-up events,
the experience records and the weekly page keep working unchanged. Rows that came from the demo account are listed in
broker_orders; trades carry detail.broker = true, the ticket, the lots, the money result and the slippage.

Files (the bridge folder is MT4's Common\\Files\\FxAnalyzer, mounted at /bridge):
  trade/commands/<seq>-<orderId>.<verb>.txt   server -> EA, one tab-separated line (not .cmd: MT4 refuses executable extensions):
      place  <orderId> <magic> <symbol> <buy|sell> <price> <sl> <tp|0> <riskMoney> <limit|stop|any> <expiresUtc> <issuedUtc>
      cancel <orderId> <magic> <issuedUtc>
      close  <orderId> <magic> <issuedUtc>
  trade/receipts/<seq>-<orderId>.<verb>.txt   EA -> server: "ok\t<ticket>" | "error\t<code>\t<text>" | "gone"
  trade/report.tsv                            EA -> server every few seconds (atomic): account, symbols, orders

The EA decides limit or stop from the price at sending time, refuses anything but a demo account, ignores commands
older than 10 minutes and computes the lots from riskMoney (1 % of that AI's own money) and the stop distance.

Rules kept from the virtual account so results stay comparable: orders live 6 hours (the server cancels them as
"expired"), one position per symbol, nothing open over the weekend (pending orders are cancelled and positions closed
ten minutes before Saturday 05:00 JST). R = (exit - entry) / (entry - sl) with the real entry and exit prices.
"""
import json
import os
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import workflow_account as account

MAGICS = {"ai": 2601, "codex": 2602}
RISK_FRACTION = 0.01
REPORT_MAX_AGE = timedelta(minutes=3)
WEEKEND_MARGIN = timedelta(minutes=10)
SEND_GRACE = timedelta(minutes=12)  # a command the EA has not answered by then (it drops it after 10) is void
EXPIRY_GRACE = timedelta(minutes=15)  # MT4's own expiry: a safety net behind the server's 6-hour cancel
# The EA also clears its magics by itself 7 minutes before Saturday 05:00 JST (behind the server's 10), so a closing
# or deletion inside this window counts as the weekend rule even when the server did not ask for it.
WEEKEND_WINDOW = WEEKEND_MARGIN + timedelta(minutes=1)


def _in_weekend_window(moment):
    if moment is None:
        return False
    cutoff = account.weekend_cutoff(moment - timedelta(seconds=1))
    return cutoff - WEEKEND_WINDOW <= moment <= cutoff
SETTINGS_KEY = "broker"
PENDING_TYPES = {2: ("buy", "limit"), 3: ("sell", "limit"), 4: ("buy", "stop"), 5: ("sell", "stop")}
MARKET_TYPES = {0: "buy", 1: "sell"}

SCHEMA = """
CREATE TABLE IF NOT EXISTS broker_orders(
  order_id TEXT PRIMARY KEY, account TEXT NOT NULL, magic INTEGER NOT NULL, sent_at TEXT NOT NULL,
  ticket INTEGER, kind TEXT, lots REAL, state TEXT NOT NULL DEFAULT 'sent', error TEXT,
  cancel_reason TEXT, cancel_sent_at TEXT, close_sent_at TEXT);
CREATE TABLE IF NOT EXISTS broker_settings(key TEXT PRIMARY KEY, value TEXT NOT NULL);
"""


def folder():
    return Path(os.environ.get("FX_TRADE_BRIDGE", "/bridge/trade"))


def ensure(db):
    db.executescript(SCHEMA)


def settings(db):
    ensure(db)
    row = db.execute("SELECT value FROM broker_settings WHERE key=?", (SETTINGS_KEY,)).fetchone()
    return {"enabled": False, "capital": {}, "enabled_at": None, **(json.loads(row[0]) if row else {})}


def save_settings(db, value):
    ensure(db)
    db.execute("INSERT INTO broker_settings(key,value) VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
               (SETTINGS_KEY, json.dumps(value)))
    db.commit()


def enabled(db, name=None):
    current = settings(db)
    return bool(current["enabled"]) and (name is None or name in MAGICS)


# ---- the EA's report ---------------------------------------------------------------------------

def _float(text):
    try:
        return float(text)
    except (TypeError, ValueError):
        return None


def _utc(text):
    try:
        value = int(float(text))
    except (TypeError, ValueError):
        return None
    return datetime.fromtimestamp(value, timezone.utc) if value > 0 else None


def read_report(path=None):
    """The EA's last report as a dict, or None. Times are UTC (the EA converts its server times)."""
    path = path or folder() / "report.tsv"
    try:
        raw = path.read_bytes()[:2_000_000].decode("utf-8", "replace")
    except OSError:
        return None
    report = {"account": None, "symbols": {}, "orders": []}
    for line in raw.splitlines():
        cells = line.rstrip("\r").split("\t")
        if cells[0] == "account" and len(cells) >= 10:
            report["account"] = {"mode": cells[1], "currency": cells[2], "balance": _float(cells[3]),
                                 "equity": _float(cells[4]), "at": _utc(cells[5]), "offset": _float(cells[6]),
                                 "version": cells[7], "trade_allowed": cells[8] == "1", "connected": cells[9] == "1"}
        elif cells[0] == "symbol" and len(cells) >= 11:
            report["symbols"][cells[1]] = {
                "bid": _float(cells[2]), "ask": _float(cells[3]), "point": _float(cells[4]),
                "digits": int(_float(cells[5]) or 0), "stoplevel": _float(cells[6]), "tickvalue": _float(cells[7]),
                "ticksize": _float(cells[8]), "minlot": _float(cells[9]), "lotstep": _float(cells[10])}
        elif cells[0] == "order" and len(cells) >= 17:
            try:
                ticket, magic, kind = int(cells[2]), int(cells[3]), int(cells[5])
            except ValueError:
                continue
            report["orders"].append({
                "live": cells[1] == "live", "ticket": ticket, "magic": magic, "comment": cells[4], "type": kind,
                "symbol": cells[6], "lots": _float(cells[7]), "open_price": _float(cells[8]), "sl": _float(cells[9]),
                "tp": _float(cells[10]), "open_time": _utc(cells[11]), "close_time": _utc(cells[12]),
                "close_price": _float(cells[13]), "profit": _float(cells[14]), "swap": _float(cells[15]),
                "commission": _float(cells[16])})
    return report if report["account"] else None


def report_fresh(report, now):
    return bool(report and report["account"]["at"] and now - report["account"]["at"] <= REPORT_MAX_AGE)


def online(report, now):
    """None when orders can go out, else why not."""
    if not report_fresh(report, now):
        return "broker_offline"
    if report["account"]["mode"] != "demo":
        return "broker_not_demo"
    if not report["account"]["connected"] or not report["account"]["trade_allowed"]:
        return "broker_trading_disabled"
    return None


# ---- commands -------------------------------------------------------------------------------

def _write_command(order_id, verb, cells):
    base = folder() / "commands"
    base.mkdir(parents=True, exist_ok=True)
    name = f"{time.time_ns():020d}-{order_id}.{verb}"
    temp = base / (name + ".tmp")
    temp.write_text("\t".join([verb, order_id, *map(str, cells)]) + "\n", encoding="ascii")
    temp.replace(base / (name + ".txt"))


def money(db, name, report):
    """That AI's own money: its starting capital plus the money result of its closed demo trades."""
    capital = float(settings(db)["capital"].get(name) or 0)
    if not capital and report:
        capital = (report["account"]["balance"] or 0) / len(MAGICS)
    closed = sum(json.loads(r[0]).get("money") or 0 for r in db.execute(
        "SELECT detail FROM trades WHERE account=? AND status='closed' AND json_extract(detail,'$.broker')", (name,)))
    return round(capital + closed, 2)


def check_place(report, symbol, side, price, sl, tp, now):
    """Extra checks for the demo account. None if fine, else the reason."""
    reason = online(report, now)
    if reason:
        return reason
    quote = report["symbols"].get(symbol)
    if not quote or not quote["bid"] or not quote["ask"]:
        return "broker_symbol_missing"
    gap = (quote["stoplevel"] or 0) * (quote["point"] or 0)
    current = quote["ask"] if side == "buy" else quote["bid"]
    if abs(price - current) <= gap or abs(price - sl) <= gap or (tp is not None and abs(tp - price) <= gap):
        return "too_close_to_price"
    return None


def send_place(db, order_id, name, symbol, side, price, sl, tp, expires_at, now, report, entry=None):
    risk = round(money(db, name, report) * RISK_FRACTION, 2)
    stamp = int(now.timestamp())
    # entry "limit" | "stop" | "any": the EA refuses (price_passed) instead of turning a limit into a stop.
    # The expiry goes along so the order also dies on MT4 if this server is down (EA v1.003: EXPIRY_GRACE later).
    _write_command(order_id, "place", [MAGICS[name], symbol, side, repr(price), repr(sl), repr(tp or 0), risk,
                                       entry if entry in ("limit", "stop") else "any",
                                       int((expires_at + EXPIRY_GRACE).timestamp()), stamp])
    db.execute("INSERT OR IGNORE INTO broker_orders(order_id,account,magic,sent_at) VALUES(?,?,?,?)",
               (order_id, name, MAGICS[name], now.isoformat()))
    return risk


def request_cancel(db, order_id, reason, now):
    row = db.execute("SELECT * FROM broker_orders WHERE order_id=?", (order_id,)).fetchone()
    if row is None or row["cancel_sent_at"]:
        return False
    _write_command(order_id, "cancel", [row["magic"], int(now.timestamp())])
    db.execute("UPDATE broker_orders SET cancel_reason=?, cancel_sent_at=? WHERE order_id=?",
               (reason, now.isoformat(), order_id))
    return True


def request_close(db, trade_id, reason, now):
    row = db.execute("SELECT * FROM broker_orders WHERE order_id=?", (trade_id,)).fetchone()
    if row is None or (row["close_sent_at"] and now - datetime.fromisoformat(row["close_sent_at"]) < SEND_GRACE):
        return False
    _write_command(trade_id, "close", [row["magic"], int(now.timestamp())])
    db.execute("UPDATE broker_orders SET close_sent_at=?, cancel_reason=? WHERE order_id=?",
               (now.isoformat(), reason, trade_id))
    return True


# ---- bringing the demo account's state into orders / trades ---------------------------------

def _receipts(db, result):
    base = folder() / "receipts"
    if not base.is_dir():
        return
    for path in sorted(base.glob("*.txt")):
        stem = path.name[:-4]
        order_id, _, verb = stem.partition("-")[2].rpartition(".")
        try:
            cells = path.read_text(encoding="utf-8", errors="replace").strip().split("\t")
        except OSError:
            continue
        if verb == "place" and cells[0] == "ok" and len(cells) > 1 and cells[1].isdigit():
            db.execute("UPDATE broker_orders SET ticket=?, state='placed' WHERE order_id=?", (int(cells[1]), order_id))
        elif verb == "place" and cells[0] == "error":
            reason = "broker_" + (cells[1] if len(cells) > 1 else "error")
            db.execute("UPDATE broker_orders SET state='failed', error=? WHERE order_id=?",
                       ("\t".join(cells[1:])[:300], order_id))
            if db.execute("UPDATE orders SET status='rejected', reject_reason=? WHERE id=? AND status='pending'",
                          (reason, order_id)).rowcount:
                result["rejected"] += 1
        elif verb in ("cancel", "close") and cells[0] == "error":
            # Try again on a later tick (e.g. the market was closed).
            column = "cancel_sent_at" if verb == "cancel" else "close_sent_at"
            db.execute(f"UPDATE broker_orders SET {column}=NULL, error=? WHERE order_id=?",
                       ("\t".join(cells[1:])[:300], order_id))
        try:
            path.unlink()
        except OSError:
            pass


def _exit_reason(ticket, trade, row):
    comment = ticket["comment"].lower()
    if "[sl]" in comment:
        return "sl"
    if "[tp]" in comment:
        return "tp"
    if row["close_sent_at"]:
        return row["cancel_reason"] or "closed"
    if _in_weekend_window(ticket["close_time"]):
        return "weekend"  # the EA's own weekend clean-up (server down)
    price, sl, tp = ticket["close_price"], trade["sl"], trade["tp"]
    if price is not None and tp is not None and abs(price - tp) < abs(price - sl):
        return "tp" if abs(price - tp) <= abs(tp - trade["entry_price"]) * 0.05 else "manual"
    return "sl" if price is not None and abs(price - sl) <= abs(sl - trade["entry_price"]) * 0.05 else "manual"


def _fill(db, order, ticket, row, result):
    entry = ticket["open_price"]
    sl = ticket["sl"] or order["sl"]
    tp = ticket["tp"] or order["tp"]
    detail = {"broker": True, "ticket": ticket["ticket"], "lots": ticket["lots"], "kind": row["kind"],
              "planned_price": order["price"], "slippage": round(entry - order["price"], 6),
              "planned_sl": order["sl"], "order_placed_at": order["placed_at"]}
    at = (ticket["open_time"] or datetime.now(timezone.utc)).isoformat()
    db.execute("UPDATE orders SET status='filled', filled_at=? WHERE id=?", (at, order["id"]))
    db.execute("""INSERT OR IGNORE INTO trades(id,account,symbol,side,entry_time,entry_price,sl,tp,detail)
                  VALUES(?,?,?,?,?,?,?,?,?)""",
               (order["id"], order["account"], order["symbol"], order["side"], at, entry, sl, tp, json.dumps(detail)))
    db.execute("UPDATE broker_orders SET state='filled', ticket=? WHERE order_id=?", (ticket["ticket"], order["id"]))
    result["filled"] += 1


def _close(db, trade, ticket, row, result):
    exit_price = ticket["close_price"]
    reason = _exit_reason(ticket, trade, row)
    r = account.r_multiple(trade["side"], trade["entry_price"], trade["sl"], exit_price)
    detail = json.loads(trade["detail"] or "{}")
    detail.update({"profit": ticket["profit"], "swap": ticket["swap"], "commission": ticket["commission"],
                   "money": round(sum(ticket[k] or 0 for k in ("profit", "swap", "commission")), 2),
                   "close_comment": ticket["comment"][:60]})
    at = (ticket["close_time"] or datetime.now(timezone.utc)).isoformat()
    db.execute("UPDATE trades SET status='closed', exit_time=?, exit_price=?, exit_reason=?, r=?, detail=? WHERE id=?",
               (at, exit_price, reason, r, json.dumps(detail), trade["id"]))
    db.execute("UPDATE broker_orders SET state='closed' WHERE order_id=?", (trade["id"],))
    result["closed"] += 1


def _sweep_orphans(db, report, now, result):
    """Live orders of the AI magics on MT4 that no pending order or open trade here stands for (e.g. a place that
    the EA carried out after the server had given up on it as broker_no_answer) are deleted or closed, so nothing
    fills unseen. Each is asked for again only after SEND_GRACE; the tickets asked for are kept in broker_settings."""
    wanted_ids, wanted_tickets = set(), set()
    for order_id, ticket in db.execute(
            """SELECT b.order_id, b.ticket FROM broker_orders b JOIN orders o ON o.id=b.order_id
               LEFT JOIN trades t ON t.id=b.order_id WHERE o.status='pending' OR t.status='open'"""):
        wanted_ids.add(order_id)
        if ticket:
            wanted_tickets.add(ticket)
    row = db.execute("SELECT value FROM broker_settings WHERE key='orphans'").fetchone()
    asked = json.loads(row[0]) if row else {}
    live = set()
    for ticket in report["orders"]:
        if not ticket["live"] or ticket["magic"] not in MAGICS.values():
            continue
        order_id = ticket["comment"].split("[")[0].strip()
        if ticket["ticket"] in wanted_tickets or order_id in wanted_ids or not order_id:
            continue
        key = str(ticket["ticket"])
        live.add(key)
        if key in asked and now - datetime.fromisoformat(asked[key]) < SEND_GRACE:
            continue
        verb = "cancel" if ticket["type"] in PENDING_TYPES else "close"
        _write_command(order_id, verb, [ticket["magic"], int(now.timestamp())])
        asked[key] = now.isoformat()
        result["orphans"] += 1
    asked = {key: at for key, at in asked.items() if key in live}
    db.execute("INSERT INTO broker_settings(key,value) VALUES('orphans',?) "
               "ON CONFLICT(key) DO UPDATE SET value=excluded.value", (json.dumps(asked),))


def reconcile(db, now, report=None):
    """Receipts, then the report: fills, closes, cancellations; then expiry and the weekend rule.
    Returns counts like workflow_account.track. Safe to run every 5 minutes; does nothing without a report."""
    ensure(db)
    result = {"filled": 0, "expired": 0, "rejected": 0, "closed": 0, "cancelled": 0, "open": 0, "orphans": 0,
              "broker": True}
    _receipts(db, result)
    report = report if report is not None else read_report()
    rows = {r["order_id"]: r for r in db.execute("SELECT * FROM broker_orders")}
    if report_fresh(report, now):
        tickets = {}
        for ticket in report["orders"]:
            if ticket["magic"] not in MAGICS.values():
                continue
            order_id = ticket["comment"].split("[")[0].strip()
            for key in (("t", ticket["ticket"]), ("c", order_id)):
                # A live ticket wins over its own history line (should not happen, but be safe).
                if key not in tickets or ticket["live"]:
                    tickets[key] = ticket
        by_ticket = {key[1]: t for key, t in tickets.items() if key[0] == "t"}

        def find(row):
            ticket = by_ticket.get(row["ticket"]) if row["ticket"] else None
            return ticket or tickets.get(("c", row["order_id"]))

        for order in db.execute("SELECT * FROM orders WHERE status='pending' AND id IN (SELECT order_id FROM broker_orders)"
                                ).fetchall():
            row = rows[order["id"]]
            ticket = find(row)
            if ticket is None:
                if row["state"] == "sent" and now - datetime.fromisoformat(row["sent_at"]) > SEND_GRACE:
                    db.execute("UPDATE orders SET status='rejected', reject_reason='broker_no_answer' WHERE id=?",
                               (order["id"],))
                    db.execute("UPDATE broker_orders SET state='failed', error='no answer' WHERE order_id=?",
                               (order["id"],))
                    result["rejected"] += 1
                continue
            if ticket["type"] in PENDING_TYPES:
                kind = PENDING_TYPES[ticket["type"]][1]
                db.execute("UPDATE broker_orders SET ticket=?, kind=?, lots=?, state=? WHERE order_id=?",
                           (ticket["ticket"], kind, ticket["lots"], "placed" if ticket["live"] else "deleted", order["id"]))
                if not ticket["live"]:
                    # Deleted on the server's request, or by MT4's own expiry / the EA's weekend clean-up (safety
                    # nets for when this server is down): both count as expired, a cancel by the trader as cancelled.
                    gone_at = ticket["close_time"]
                    by_rule = row["cancel_reason"] in ("expired", "weekend") or (
                        row["cancel_reason"] is None and gone_at is not None
                        and (gone_at >= datetime.fromisoformat(order["expires_at"]) or _in_weekend_window(gone_at)))
                    status = "expired" if by_rule else "cancelled"
                    db.execute("UPDATE orders SET status=? WHERE id=?", (status, order["id"]))
                    result["expired" if status == "expired" else "cancelled"] += 1
                continue
            if ticket["type"] in MARKET_TYPES:
                row = {**dict(row), "kind": row["kind"] or "market", "lots": ticket["lots"]}
                _fill(db, order, ticket, row, result)
                # One position per symbol: a cancelled order that filled before the cancel arrived is closed at once.
                if db.execute("SELECT COUNT(*) FROM trades WHERE account=? AND symbol=? AND status='open'",
                              (order["account"], order["symbol"])).fetchone()[0] > 1:
                    request_close(db, order["id"], "duplicate", now)
        rows = {r["order_id"]: r for r in db.execute("SELECT * FROM broker_orders")}
        for trade in db.execute("SELECT * FROM trades WHERE status='open' AND id IN (SELECT order_id FROM broker_orders)"
                                ).fetchall():
            ticket = find(rows[trade["id"]])
            if ticket is not None and not ticket["live"] and ticket["type"] in MARKET_TYPES:
                _close(db, trade, ticket, rows[trade["id"]], result)
        _sweep_orphans(db, report, now, result)
    # The 6-hour lifetime and the weekend rule, as for the virtual account.
    weekend = now >= account.weekend_cutoff(now) - WEEKEND_MARGIN
    for order in db.execute("""SELECT o.id, o.expires_at FROM orders o JOIN broker_orders b ON b.order_id=o.id
                               WHERE o.status='pending' AND b.cancel_sent_at IS NULL""").fetchall():
        if weekend or now >= datetime.fromisoformat(order["expires_at"]):
            request_cancel(db, order["id"], "weekend" if weekend else "expired", now)
    if weekend:
        for trade in db.execute("SELECT id FROM trades WHERE status='open' AND id IN (SELECT order_id FROM broker_orders)"
                                ).fetchall():
            request_close(db, trade["id"], "weekend", now)
    result["open"] = db.execute("SELECT COUNT(*) FROM trades WHERE status='open' AND id IN "
                                "(SELECT order_id FROM broker_orders)").fetchone()[0]
    db.commit()
    return result


def quotes(report, symbols):
    """Bid / ask / spread the AI sees, from the demo account."""
    out = {}
    for symbol in symbols:
        quote = (report or {}).get("symbols", {}).get(symbol)
        if quote and quote["bid"] and quote["ask"]:
            out[symbol] = {"bid": quote["bid"], "ask": quote["ask"], "spread": round(quote["ask"] - quote["bid"], 6),
                           "minDistance": round((quote["stoplevel"] or 0) * (quote["point"] or 0), 6)}
    return out


def overview(db, now=None):
    """For /ai-trade/status and the page: settings, the EA's state and each AI's money."""
    now = now or datetime.now(timezone.utc)
    report = read_report()
    current = settings(db)
    info = {"enabled": current["enabled"], "enabled_at": current["enabled_at"], "capital": current["capital"],
            "online": online(report, now) is None, "problem": online(report, now)}
    if report:
        acc = report["account"]
        info.update({"mode": acc["mode"], "currency": acc["currency"], "balance": acc["balance"],
                     "equity": acc["equity"], "report_at": acc["at"] and acc["at"].isoformat(), "ea": acc["version"]})
    info["money"] = {name: money(db, name, report) for name in MAGICS}
    info["magic"] = MAGICS
    return info


def configure(db, body, now=None):
    """POST /ai-trade/broker {"enabled": true|false, "capital": {"ai": n, "codex": n}}.
    Without capital, enabling gives each AI half of the demo balance as its starting money."""
    now = now or datetime.now(timezone.utc)
    current = settings(db)
    if "enabled" in body:
        if not isinstance(body["enabled"], bool):
            raise ValueError("enabled must be true or false")
        if body["enabled"] and not current["enabled"]:
            report = read_report()
            problem = online(report, now)
            if problem:
                raise ValueError(problem)
            if not current["capital"]:
                half = round((report["account"]["balance"] or 0) / len(MAGICS), 2)
                current["capital"] = {name: half for name in MAGICS}
            current["enabled_at"] = now.isoformat()
        current["enabled"] = body["enabled"]
    if isinstance(body.get("capital"), dict):
        for name, value in body["capital"].items():
            if name in MAGICS and isinstance(value, (int, float)) and not isinstance(value, bool) and value > 0:
                current["capital"][name] = float(value)
    save_settings(db, current)
    return overview(db, now)
