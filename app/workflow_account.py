"""Virtual account: orders from the user's MT4 arrows (and later the short-term AI), tracked on real bars.

Rules (fixed, so results stay comparable over time):
- Separate accounts per source ("user", "ai" = Claude, "codex" = Codex). Results are counted in R: 1 R = the 1 % risked per trade.
- No spread. A stop-loss is required; JP225 is not traded.
- An order is a price: it fills on the first closed M5 bar at/after its time whose range touches the price,
  within 6 hours; otherwise it expires.
- One open position per symbol per account; an order that would fill while one is open is rejected.
- Exits are checked from the bar after the fill bar. SL and TP in the same M5 bar: decide on M1 bars,
  and count it as SL when M1 cannot tell.
- Weekend: anything still open at Saturday 05:00 JST is closed at the last close before that.

Practice account ("practice"): trades the user makes on the Main-PC replay chart (right side hidden, the
`time_point` line is "now"). The practice EA judges them on the Main PC's own history (much longer than
ours) and sends each finished trade here; we validate it, recompute R and keep it apart from user/ai.
"""
import re
import json
import sqlite3
from contextlib import closing
from datetime import datetime, timedelta, timezone
from threading import Lock

from fx_analyzer_mcp.bridge import load_config
from market_data import ReadOnlyEventStore
from workflow_memory import as_time, valid_price
import workflow_experience as experience

LOCK = Lock()
ORDER_LIFETIME = timedelta(hours=6)
M5, M1 = timedelta(minutes=5), timedelta(minutes=1)
BAR_LIMITS = {"M5": 5000, "M1": 6000}
EXCLUDED_PREFIXES = ("JP225",)
ACCOUNTS = ("user", "ai", "codex")  # ai = the Claude trader, codex = the Codex trader (workflow_ai_trade)
PRACTICE = "practice"
REPORT_ACCOUNTS = ACCOUNTS + (PRACTICE,)
PRACTICE_ID = re.compile(r"[A-Za-z0-9_-]{8,80}")
PRACTICE_EXITS = {"sl", "tp", "sl_same_bar", "tp_same_bar", "manual", "weekend"}
# A practice trade whose rationale contains this tag recreates a real trade on the replay chart: it is
# recorded in the "user" account instead of "practice" (the user's real trades, until the MT4 account
# history is imported directly).
REAL_TRADE_TAG = "実トレード再現"

SCHEMA = """
CREATE TABLE IF NOT EXISTS orders(
  id TEXT PRIMARY KEY, account TEXT NOT NULL, symbol TEXT NOT NULL, side TEXT NOT NULL,
  price REAL NOT NULL, sl REAL, tp REAL, placed_at TEXT NOT NULL, expires_at TEXT NOT NULL,
  rationale TEXT NOT NULL DEFAULT '', source_ref TEXT, created TEXT NOT NULL,
  status TEXT NOT NULL DEFAULT 'pending', reject_reason TEXT, filled_at TEXT);
CREATE TABLE IF NOT EXISTS trades(
  id TEXT PRIMARY KEY, account TEXT NOT NULL, symbol TEXT NOT NULL, side TEXT NOT NULL,
  entry_time TEXT NOT NULL, entry_price REAL NOT NULL, sl REAL NOT NULL, tp REAL,
  status TEXT NOT NULL DEFAULT 'open', exit_time TEXT, exit_price REAL, exit_reason TEXT, r REAL,
  detail TEXT NOT NULL DEFAULT '{}');
CREATE INDEX IF NOT EXISTS orders_pending ON orders(status, account, symbol);
CREATE INDEX IF NOT EXISTS trades_open ON trades(status, account, symbol);
CREATE TABLE IF NOT EXISTS broker_orders(
  order_id TEXT PRIMARY KEY, account TEXT NOT NULL, magic INTEGER NOT NULL, sent_at TEXT NOT NULL,
  ticket INTEGER, kind TEXT, lots REAL, state TEXT NOT NULL DEFAULT 'sent', error TEXT,
  cancel_reason TEXT, cancel_sent_at TEXT, close_sent_at TEXT);
"""
# Orders and trades listed in broker_orders were sent to the MT4 demo account (workflow_broker): the demo account,
# not the bar replay below, decides their fills and exits.
NOT_BROKER = "id NOT IN (SELECT order_id FROM broker_orders)"


def db_path():
    return load_config().database.parent / "virtual-account.sqlite3"


def connection(path=None):
    db = sqlite3.connect(path or db_path(), timeout=30)
    db.row_factory = sqlite3.Row
    db.execute("PRAGMA journal_mode=WAL")
    db.executescript(SCHEMA)
    return db


def _now():
    return datetime.now(timezone.utc)


def weekend_cutoff(moment):
    """Saturday 05:00 JST (Friday 20:00 UTC) that ends the trading week containing `moment`."""
    friday = (moment - timedelta(days=(moment.weekday() - 4) % 7)).replace(hour=20, minute=0, second=0, microsecond=0)
    return friday if friday > moment else friday + timedelta(days=7)


def excluded(symbol):
    return symbol.startswith(EXCLUDED_PREFIXES)


def r_multiple(side, entry, sl, exit_price):
    risk = abs(entry - sl)
    move = (exit_price - entry) if side == "buy" else (entry - exit_price)
    return round(move / risk, 3) if risk else 0.0


def check_order(side, price, sl, tp):
    """Return None if the order is acceptable, else the reason it is not."""
    if sl is None:
        return "no_stop"
    if (side == "buy" and not sl < price) or (side == "sell" and not sl > price):
        return "stop_on_wrong_side"
    if tp is not None and ((side == "buy" and not tp > price) or (side == "sell" and not tp < price)):
        return "target_on_wrong_side"
    return None


# ---- orders ----------------------------------------------------------------------------------

def place_order(db, order_id, account, symbol, side, price, sl, tp, placed_at, rationale="", source_ref=None):
    """Insert one order (idempotent by id). Invalid orders are kept as rejected, with the reason."""
    if db.execute("SELECT 1 FROM orders WHERE id=?", (order_id,)).fetchone():
        return False
    reason = "symbol_excluded" if excluded(symbol) else check_order(side, price, sl, tp)
    db.execute("""INSERT INTO orders(id,account,symbol,side,price,sl,tp,placed_at,expires_at,rationale,source_ref,created,
                  status,reject_reason) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
               (order_id, account, symbol, side, price, sl, tp, placed_at.isoformat(),
                (placed_at + ORDER_LIFETIME).isoformat(), rationale[:4000], source_ref, _now().isoformat(),
                "rejected" if reason else "pending", reason))
    return True


def import_user_orders(db, exp_path=None):
    """Every user arrow in the experience records becomes one order in the user account."""
    experience.import_user_arrows(exp_path)
    added = 0
    with closing(experience.connection(exp_path)) as exp:
        for row in exp.execute("SELECT * FROM records WHERE kind='user_arrow'"):
            placed = as_time(row["entry_time"])
            if placed is None:
                continue
            added += place_order(db, row["id"], "user", row["symbol"], row["side"], row["entry_price"],
                                 row["sl"], row["tp"], placed, row["rationale"], row["source_ref"])
    return added


# ---- bars ------------------------------------------------------------------------------------

def load_bars(store, target):
    """Closed M5 and M1 bars, oldest first, as (open_time, open, high, low, close)."""
    context = store.analysis_context(target["source_id"], target["chart_id"], target["symbol"], BAR_LIMITS)
    series = {}
    for frame in ("M5", "M1"):
        rows = []
        for bar in context.get("bars", {}).get(frame, []):
            opened = as_time(bar.get("open_time"))
            if opened is None or bar.get("is_closed") is not True:
                continue
            values = [bar.get(key) for key in ("open", "high", "low", "close")]
            if all(valid_price(v) for v in values):
                rows.append((opened, *values))
        rows.sort()
        series[frame] = rows
    return series


def touched(bar, price):
    return bar[3] <= price <= bar[2]


def find_fill(bars, price, placed_at, expires_at):
    """First closed M5 bar starting in the bar that contains placed_at, up to expiry, that touches price."""
    start = placed_at - timedelta(seconds=placed_at.timestamp() % 300)
    if bars and bars[0][0] > start:
        return None, "out_of_data"  # placed before the stored M5 history begins
    for bar in bars:
        if bar[0] < start:
            continue
        if bar[0] >= expires_at:
            return None, "expired"
        if touched(bar, price):
            return bar, None
    return None, "waiting"


def same_bar_order(m1_bars, start, side, sl, tp):
    """Inside one M5 bar where both levels were touched: which came first on M1? 'tp', or 'sl' when unclear."""
    for bar in m1_bars:
        if not start <= bar[0] < start + M5:
            continue
        hit_sl = bar[3] <= sl if side == "buy" else bar[2] >= sl
        hit_tp = bar[2] >= tp if side == "buy" else bar[3] <= tp
        if hit_sl:
            return "sl"
        if hit_tp:
            return "tp"
    return "sl"


def walk_exit(series, side, entry_time, sl, tp, now):
    """Follow a position bar by bar. Returns (exit_time, exit_price, reason) or None while still open."""
    cutoff = weekend_cutoff(entry_time)
    for bar in series["M5"]:
        opened = bar[0]
        if opened <= entry_time:
            continue
        if opened + M5 > cutoff:
            break
        hit_sl = bar[3] <= sl if side == "buy" else bar[2] >= sl
        hit_tp = tp is not None and (bar[2] >= tp if side == "buy" else bar[3] <= tp)
        if hit_sl and hit_tp:
            first = same_bar_order(series["M1"], opened, side, sl, tp)
            return (opened + M5, sl if first == "sl" else tp, first + "_same_bar")
        if hit_sl:
            return opened + M5, sl, "sl"
        if hit_tp:
            return opened + M5, tp, "tp"
    if now >= cutoff:
        last = [bar for bar in series["M5"] if bar[0] > entry_time and bar[0] + M5 <= cutoff]
        if last:
            return last[-1][0] + M5, last[-1][4], "weekend"
        return cutoff, None, "weekend"
    return None


# ---- tracking --------------------------------------------------------------------------------

def track(path=None, exp_path=None, store=None, now=None, accounts=ACCOUNTS, import_user=True):
    """Import new user arrows, fill or expire orders, and close positions. Safe to run every 5 minutes.

    The AI tick calls this with accounts=("ai", "codex"), import_user=False: only the AI accounts move.
    """
    config = load_config()
    store = store or ReadOnlyEventStore(config.database)
    targets = {t["symbol"]: t for t in config.targets}
    now = now or _now()
    accounts = tuple(a for a in accounts if a in ACCOUNTS)
    marks = ",".join("?" * len(accounts))
    result = {"imported": 0, "filled": 0, "expired": 0, "rejected": 0, "closed": 0, "open": 0}
    with LOCK, closing(connection(path)) as db, db:
        if import_user and "user" in accounts:
            result["imported"] = import_user_orders(db, exp_path)
        symbols = {row["symbol"] for row in db.execute(
            f"""SELECT symbol FROM orders WHERE status='pending' AND account IN ({marks}) AND {NOT_BROKER}
                UNION SELECT symbol FROM trades WHERE status='open' AND account IN ({marks}) AND {NOT_BROKER}""",
            accounts * 2)}
        for symbol in symbols:
            target = targets.get(symbol)
            if target is None:
                continue
            series = load_bars(store, target)
            for account in accounts:
                _track_symbol(db, account, symbol, series, now, result)
        result["open"] = db.execute(f"SELECT COUNT(*) FROM trades WHERE status='open' AND account IN ({marks}) AND {NOT_BROKER}",
                                    accounts).fetchone()[0]
    return result


def _close_if_done(db, trade, series, now, result):
    entry_time = as_time(trade["entry_time"])
    done = walk_exit(series, trade["side"], entry_time, trade["sl"], trade["tp"], now)
    if done is None:
        return False
    exit_time, exit_price, reason = done
    r = r_multiple(trade["side"], trade["entry_price"], trade["sl"], exit_price) if exit_price is not None else None
    db.execute("UPDATE trades SET status='closed', exit_time=?, exit_price=?, exit_reason=?, r=? WHERE id=?",
               (exit_time.isoformat(), exit_price, reason, r, trade["id"]))
    result["closed"] += 1
    return True


def _track_symbol(db, account, symbol, series, now, result):
    """Replay this account's orders for one symbol in time order against the open position."""
    open_trade = db.execute(f"SELECT * FROM trades WHERE status='open' AND account=? AND symbol=? AND {NOT_BROKER}",
                            (account, symbol)).fetchone()
    pending = db.execute(f"SELECT * FROM orders WHERE status='pending' AND account=? AND symbol=? AND {NOT_BROKER} "
                         "ORDER BY placed_at", (account, symbol)).fetchall()
    for order in pending:
        bar, state = find_fill(series["M5"], order["price"], as_time(order["placed_at"]), as_time(order["expires_at"]))
        if state == "out_of_data":
            db.execute("UPDATE orders SET status='rejected', reject_reason='out_of_data' WHERE id=?", (order["id"],))
            result["rejected"] += 1
            continue
        if bar is None:
            if state == "expired" or (state == "waiting" and now >= as_time(order["expires_at"]) + M5):
                db.execute("UPDATE orders SET status='expired' WHERE id=?", (order["id"],))
                result["expired"] += 1
            continue
        fill_time = bar[0]
        if open_trade is not None:
            if not _close_if_done(db, open_trade, _until(series, fill_time), fill_time, result):
                db.execute("UPDATE orders SET status='rejected', reject_reason='position_open' WHERE id=?", (order["id"],))
                result["rejected"] += 1
                continue
            open_trade = None
        if fill_time + M5 > weekend_cutoff(fill_time):
            db.execute("UPDATE orders SET status='rejected', reject_reason='weekend' WHERE id=?", (order["id"],))
            result["rejected"] += 1
            continue
        db.execute("UPDATE orders SET status='filled', filled_at=? WHERE id=?", (fill_time.isoformat(), order["id"]))
        db.execute("""INSERT OR IGNORE INTO trades(id,account,symbol,side,entry_time,entry_price,sl,tp,detail)
                      VALUES(?,?,?,?,?,?,?,?,?)""",
                   (order["id"], account, symbol, order["side"], fill_time.isoformat(), order["price"],
                    order["sl"], order["tp"], json.dumps({"order_placed_at": order["placed_at"]})))
        result["filled"] += 1
        open_trade = db.execute("SELECT * FROM trades WHERE id=?", (order["id"],)).fetchone()
    if open_trade is not None:
        _close_if_done(db, open_trade, series, now, result)


def _until(series, moment):
    """Bars that had closed by `moment`, for deciding whether a position was already flat then."""
    return {frame: [bar for bar in rows if bar[0] + (M5 if frame == "M5" else M1) <= moment]
            for frame, rows in series.items()}


# ---- practice --------------------------------------------------------------------------------

def _price(value):
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not valid_price(value) or value <= 0:
        raise ValueError("invalid price")
    return float(value)


def record_practice(trade, path=None):
    """Store one finished practice trade from the Main-PC practice EA. Idempotent by id."""
    if not isinstance(trade, dict):
        raise ValueError("trade must be an object")
    trade_id, symbol, side = trade.get("id"), trade.get("symbol"), trade.get("side")
    if not isinstance(trade_id, str) or not PRACTICE_ID.fullmatch(trade_id):
        raise ValueError("invalid id")
    if not isinstance(symbol, str) or not 1 <= len(symbol) <= 40 or side not in ("buy", "sell"):
        raise ValueError("invalid symbol or side")
    entry_time, exit_time = as_time(trade.get("entry_time")), as_time(trade.get("exit_time"))
    if entry_time is None or exit_time is None or exit_time < entry_time:
        raise ValueError("invalid times")
    entry, sl, exit_price = _price(trade.get("entry_price")), _price(trade.get("sl")), _price(trade.get("exit_price"))
    tp = None if trade.get("tp") is None else _price(trade.get("tp"))
    reason = check_order(side, entry, sl, tp)
    if reason:
        raise ValueError(reason)
    exit_reason = trade.get("exit_reason")
    if exit_reason not in PRACTICE_EXITS:
        raise ValueError("invalid exit_reason")
    detail = {"practice": True, "recorded_at": _now().isoformat()}
    for key, limit in (("rationale", 2000), ("timeframe", 8), ("note", 2000)):
        if isinstance(trade.get(key), str):
            detail[key] = trade[key][:limit]
    if trade.get("final_sl") is not None:
        detail["final_sl"] = _price(trade["final_sl"])
    r = r_multiple(side, entry, sl, exit_price)
    account = PRACTICE
    if REAL_TRADE_TAG in detail.get("rationale", ""):
        account = "user"
        detail["source"] = "practice_replay"
    with LOCK, closing(connection(path)) as db, db:
        added = db.execute("""INSERT OR IGNORE INTO trades(id,account,symbol,side,entry_time,entry_price,sl,tp,status,
                              exit_time,exit_price,exit_reason,r,detail) VALUES(?,?,?,?,?,?,?,?,'closed',?,?,?,?,?)""",
                           (trade_id, account, symbol, side, entry_time.isoformat(), entry, sl, tp,
                            exit_time.isoformat(), exit_price, exit_reason, r, json.dumps(detail, ensure_ascii=False)))
    return {"recorded": added.rowcount == 1, "id": trade_id, "account": account, "r": r}


# ---- reporting -------------------------------------------------------------------------------

def summary(path=None):
    with closing(connection(path)) as db:
        accounts = {}
        for account in REPORT_ACCOUNTS:
            closed = db.execute("""SELECT * FROM trades WHERE account=? AND status='closed' AND r IS NOT NULL
                                   ORDER BY exit_time""", (account,)).fetchall()
            total = peak = drawdown = 0.0
            for trade in closed:
                total += trade["r"]
                peak = max(peak, total)
                drawdown = max(drawdown, peak - total)
            wins = [t["r"] for t in closed if t["r"] > 0]
            accounts[account] = {
                "trades": len(closed), "wins": len(wins), "losses": len(closed) - len(wins),
                "win_rate": round(len(wins) / len(closed), 3) if closed else None,
                "total_r": round(total, 2), "avg_r": round(total / len(closed), 3) if closed else None,
                "max_drawdown_r": round(drawdown, 2),
                "open": [dict(row) for row in db.execute(
                    "SELECT id,symbol,side,entry_time,entry_price,sl,tp FROM trades WHERE account=? AND status='open'", (account,))],
                "pending": db.execute("SELECT COUNT(*) FROM orders WHERE account=? AND status='pending'", (account,)).fetchone()[0],
                "rejected": {row[0]: row[1] for row in db.execute(
                    "SELECT reject_reason, COUNT(*) FROM orders WHERE account=? AND status='rejected' GROUP BY 1", (account,))},
                "expired": db.execute("SELECT COUNT(*) FROM orders WHERE account=? AND status='expired'", (account,)).fetchone()[0],
                "cancelled": db.execute("SELECT COUNT(*) FROM orders WHERE account=? AND status='cancelled'", (account,)).fetchone()[0],
                "recent": [dict(row) for row in db.execute(
                    """SELECT id,symbol,side,entry_time,entry_price,sl,tp,exit_time,exit_price,exit_reason,r,
                       json_extract(detail,'$.rationale') AS rationale FROM trades WHERE account=? AND status='closed' ORDER BY exit_time DESC LIMIT 20""", (account,))],
            }
    return {"accounts": accounts, "rules": {"risk_per_trade": "1R = 1%", "spread": 0, "order_lifetime_hours": 6,
                                            "weekend_close": "Sat 05:00 JST", "excluded": list(EXCLUDED_PREFIXES)}}
