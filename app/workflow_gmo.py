"""Bars from GMO Coin's public FX API (no account, no key) for symbols without an MT4 chart. User request 2026-12-12.

A target in config.toml with source_id "gmo" is fed from here instead of from the MT4 collector EA:

    [[targets]]
    source_id = "gmo"
    chart_id = "Chart-EURJPY"
    symbol = "EURJPY#"

POST /collect (every 5 minutes) calls collect() after the MT4 collection. The bars go into the same event store, in the
same format as the EA's events, so every reader (six-hour directions, move notices, experience) works unchanged.

- BID prices, like MT4 charts. Only the 5-minute bars are fetched; H1 is built from them (checked 2026-12-12: equal to
  GMO's own H1). M15, H4, D1 and W1 are built here too, because GMO's day starts at 6:00 JST and its H4 at 0:00 UTC:
  the cuts here follow the MT4 server clock (a day ends at 17:00 New York; W1 opens on Sunday 0:00 server time).
- Own history in gmo-bars.sqlite3, next to the market database. Run once per new symbol:
      python /app/workflow_gmo.py backfill
- Market closed: one last event, then nothing until it opens, so the chart goes "stale" like the MT4 ones.
- No hand-drawn lines from here (the main PC's FxAnalyzerDrawings still works for the symbol).
"""
import json
import sqlite3
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from contextlib import closing
from datetime import date, datetime, timedelta, timezone
from zoneinfo import ZoneInfo

from fx_analyzer_mcp.bridge import load_config
from fx_analyzer_mcp.deltas import EventStore
from fx_analyzer_mcp.review_export import LIMITS

SOURCE = "gmo"
API = "https://forex-api.coin.z.com/public/v1/"
SETTINGS = "gmo-bid-v1"
UTC = timezone.utc
NEW_YORK = ZoneInfo("America/New_York")
SERVER_AHEAD = timedelta(hours=7)    # MT4 server clock = New York + 7 hours (UTC+2, +3 in US summer time)
GMO_DAY = timedelta(hours=3)         # GMO's date changes at 6:00 JST = 21:00 UTC
SMA_EXTRA = 75
HOUR_DAYS = 400                      # 200 daily bars + 75 for the average, weekends included
M5_DAYS = 14                         # 1500 + 75 five-minute bars
KEEP_M5 = timedelta(days=30)
FIRST_YEAR = 2023                    # GMO has nothing older
MAX_DATES = 12                       # dates per collection after a long stop; the rest follows on the next ones
TIMEOUT = 5
BUDGET = 20                          # seconds for all symbols; n8n waits 60 for /collect

SCHEMA = """
CREATE TABLE IF NOT EXISTS bars(symbol TEXT, frame TEXT, t INTEGER, o REAL, h REAL, l REAL, c REAL,
  PRIMARY KEY(symbol, frame, t)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS meta(symbol TEXT, key TEXT, value TEXT, PRIMARY KEY(symbol, key));
"""


class GmoError(ValueError):
    """GMO gave no usable answer."""


def db_path():
    return load_config().database.parent / "gmo-bars.sqlite3"


def pair(symbol):
    """EURJPY# -> EUR_JPY."""
    name = symbol.rstrip("#")
    if len(name) != 6 or not (name.isascii() and name.isalpha()):
        raise GmoError("unsupported symbol")
    return f"{name[:3]}_{name[3:]}".upper()


# ---- GMO API -------------------------------------------------------------------------------

def call(path, **params):
    url = API + path + ("?" + urllib.parse.urlencode(params) if params else "")
    with urllib.request.urlopen(url, timeout=TIMEOUT) as reply:
        body = json.load(reply)
    if not isinstance(body, dict) or body.get("status") != 0:
        raise GmoError("GMO error reply")
    return body.get("data")


def klines(symbol, interval, when):
    """[(open time in epoch seconds, open, high, low, close)]; empty when GMO has nothing for that date."""
    try:
        data = call("klines", symbol=pair(symbol), priceType="BID", interval=interval, date=when)
    except urllib.error.HTTPError as error:
        if error.code == 404:
            return []
        raise
    rows = []
    for bar in data or []:
        o, h, l, c = (float(bar[key]) for key in ("open", "high", "low", "close"))
        if not 0 < l <= min(o, c) <= max(o, c) <= h < float("inf"):
            raise GmoError("invalid bar")
        rows.append((int(bar["openTime"]) // 1000, o, h, l, c))
    return rows


def ticker(symbol):
    """(market open?, time of the last price)."""
    for row in call("ticker") or []:
        if row.get("symbol") == pair(symbol):
            return row.get("status") == "OPEN", datetime.fromisoformat(row["timestamp"].replace("Z", "+00:00"))
    raise GmoError("symbol not in ticker")


# ---- time cuts -----------------------------------------------------------------------------

def gmo_date(moment):
    return (moment + GMO_DAY).date()


def weekdays(first, last):
    days = (first + timedelta(days=n) for n in range((last - first).days + 1))
    return [day for day in days if day.weekday() < 5]


def _server(epoch):
    return datetime.fromtimestamp(epoch, UTC).astimezone(NEW_YORK).replace(tzinfo=None) + SERVER_AHEAD


def _epoch(server):
    return int((server - SERVER_AHEAD).replace(tzinfo=NEW_YORK).timestamp())


def cut(frame, epoch):
    """(open, end) of the bar of this timeframe that holds the moment, in epoch seconds."""
    step = {"M5": 300, "M15": 900, "H1": 3600}.get(frame)
    if step:
        start = epoch - epoch % step
        return start, start + step
    at = _server(epoch)
    day = at.replace(hour=0, minute=0, second=0, microsecond=0)
    if frame == "H4":
        start, length = day + timedelta(hours=at.hour // 4 * 4), timedelta(hours=4)
    elif frame == "D1":
        start, length = day, timedelta(days=1)
    else:
        start, length = day - timedelta(days=(at.weekday() + 1) % 7), timedelta(days=7)
    return _epoch(start), _epoch(start + length)


def build(frame, rows):
    """Larger bars from smaller ones (oldest first): [(open, end, o, h, l, c)]."""
    result = []
    for t, o, h, l, c in rows:
        if result and result[-1][0] <= t < result[-1][1]:
            last = result[-1]
            last[3], last[4], last[5] = max(last[3], h), min(last[4], l), c
        else:
            result.append([*cut(frame, t), o, h, l, c])
    return result


# ---- own history ---------------------------------------------------------------------------

def connect(path=None):
    db = sqlite3.connect(path or db_path(), timeout=10)
    db.executescript(SCHEMA)
    return db


def save(db, symbol, frame, rows):
    db.executemany("INSERT OR REPLACE INTO bars VALUES(?,?,?,?,?,?,?)", [(symbol, frame, *row) for row in rows])


def stored(db, symbol, frame, count=None):
    rows = db.execute("SELECT t,o,h,l,c FROM bars WHERE symbol=? AND frame=? ORDER BY t DESC LIMIT ?",
                      (symbol, frame, -1 if count is None else count)).fetchall()
    return rows[::-1]


def get_meta(db, symbol, key):
    row = db.execute("SELECT value FROM meta WHERE symbol=? AND key=?", (symbol, key)).fetchone()
    return row[0] if row else None


def set_meta(db, symbol, key, value):
    db.execute("INSERT OR REPLACE INTO meta VALUES(?,?,?)", (symbol, key, value))


def save_m5(db, symbol, rows, now):
    """Five-minute bars of whole GMO dates, and the hours they make."""
    rows = [row for row in rows if row[0] <= now.timestamp()]
    save(db, symbol, "M5", rows)
    save(db, symbol, "H1", [(b[0], *b[2:]) for b in build("H1", rows)])


def backfill(symbol, path=None, now=None, pause=0.2, log=print):
    """The history once (about 300 small requests). Can be stopped and run again: finished dates are skipped."""
    now = now or datetime.now(UTC)
    today = gmo_date(now)
    with closing(connect(path)) as db:
        for day in weekdays(today - timedelta(days=HOUR_DAYS), today - timedelta(days=1)):
            key = f"H1:{day:%Y%m%d}"
            if get_meta(db, symbol, key):
                continue
            rows = klines(symbol, "1hour", f"{day:%Y%m%d}")
            with db:
                save(db, symbol, "H1", rows)
                set_meta(db, symbol, key, str(len(rows)))
            time.sleep(pause)
        for year in range(FIRST_YEAR, today.year + 1):
            rows = klines(symbol, "1day", str(year))
            with db:
                save(db, symbol, "DAY", rows)
            time.sleep(pause)
        for day in weekdays(today - timedelta(days=M5_DAYS), today):
            rows = klines(symbol, "5min", f"{day:%Y%m%d}")
            with db:
                save_m5(db, symbol, rows, now)
            time.sleep(pause)
        if not stored(db, symbol, "M5", 1) or not stored(db, symbol, "H1", 1):
            raise GmoError("no bars")
        with db:
            set_meta(db, symbol, "ready", now.isoformat())
        counts = dict(db.execute("SELECT frame,COUNT(*) FROM bars WHERE symbol=? GROUP BY frame", (symbol,)))
    log(symbol, counts)
    return counts


def frames(db, symbol):
    """Every timeframe the readers use: {frame: [(open, end, o, h, l, c)]}, oldest first."""
    m5 = stored(db, symbol, "M5", (LIMITS["M5"] + SMA_EXTRA) * 2)
    h1 = stored(db, symbol, "H1")
    # The oldest part may start in the middle of a bar: that first bar is dropped.
    result = {"M5": build("M5", m5), "M15": build("M15", m5)[1:], "H1": build("H1", h1),
              "H4": build("H4", h1)[1:], "D1": build("D1", h1)[1:]}
    weeks = build("W1", h1)[1:]
    older = [week for week in build("W1", stored(db, symbol, "DAY"))[1:] if not weeks or week[0] < weeks[0][0]]
    result["W1"] = older + weeks
    return result


# ---- events --------------------------------------------------------------------------------

def iso(epoch):
    return datetime.fromtimestamp(epoch, UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def event_bars(series, captured, since=None):
    """The bars for one event: all of them up to the readers' limits, or (since) only what can have changed."""
    result = []
    for frame, bars in series.items():
        closes = [bar[5] for bar in bars]
        first = max(0, len(bars) - LIMITS[frame])
        if since is not None:
            changed = next((i for i, bar in enumerate(bars) if bar[1] > since), len(bars))
            first = max(first, changed - 2)
        for i in range(first, len(bars)):
            start, end, o, h, l, c = bars[i]
            sma = {n: round(sum(closes[i - n + 1:i + 1]) / n, 10) if i + 1 >= n else None for n in (21, 75)}
            result.append({"timeframe": frame, "open_time": iso(start), "is_closed": end <= captured, "open": o,
                           "high": h, "low": l, "close": c, "sma21": sma[21], "sma75": sma[75]})
    return result


def head_of(store, target):
    with store.connection() as db:
        row = db.execute("""SELECT e.event_id, e.event_sequence, e.stream_id, e.captured_at, e.symbol, e.payload
                            FROM heads h JOIN events e ON e.id=h.event_pk WHERE h.source_id=? AND h.chart_id=?""",
                         (target["source_id"], target["chart_id"])).fetchone()
        return dict(row) if row else None


def publish(store, target, series, now, last_tick):
    captured = int(now.timestamp())
    head = head_of(store, target)
    delta = bool(head) and head["symbol"] == target["symbol"] and json.loads(head["payload"])["settings_version"] == SETTINGS
    since = datetime.fromisoformat(head["captured_at"]).timestamp() if delta else None
    sequence = head["event_sequence"] + 1 if head else 1
    return store.apply({
        "schema_version": 2, "source_id": target["source_id"], "chart_id": target["chart_id"], "symbol": target["symbol"],
        "event_id": f"{target['chart_id']}-{sequence}", "event_sequence": sequence,
        "stream_id": head["stream_id"] if delta else f"gmo-{uuid.uuid4().hex[:12]}",
        "previous_event_id": head["event_id"] if delta else None, "mode": "delta" if delta else "baseline",
        "captured_at": iso(captured), "chart_timeframe": "H1", "sma_applied_price": "close",
        "settings_version": SETTINGS, "request_ids": [], "bars_upsert": event_bars(series, captured, since),
        "objects_upsert": [], "objects_delete": [],
        "observation_status": {"connected": True, "history_complete": True,
                               "last_tick_at": iso(min(captured, int(last_tick)))},
    })


def update(target, store, path=None, now=None, deadline=None):
    """One symbol: fetch the new five-minute bars and publish them. Returns a short status."""
    symbol = target["symbol"]
    now = now or datetime.now(UTC)
    with closing(connect(path)) as db:
        if not get_meta(db, symbol, "ready"):
            return "backfill_needed"
        is_open, priced_at = ticker(symbol)
        if is_open:
            with db:
                db.execute("DELETE FROM meta WHERE symbol=? AND key='closed'", (symbol,))
        elif get_meta(db, symbol, "closed"):
            return "market_closed"
        newest = stored(db, symbol, "M5", 1)[0][0]
        days = weekdays(gmo_date(datetime.fromtimestamp(newest, UTC)), gmo_date(now))
        for day in days[:MAX_DATES]:
            if deadline is not None and time.monotonic() > deadline:
                raise TimeoutError("GMO is slow")
            rows = klines(symbol, "5min", f"{day:%Y%m%d}")
            with db:
                save_m5(db, symbol, rows, now)
        with db:
            db.execute("DELETE FROM bars WHERE symbol=? AND frame='M5' AND t<?", (symbol, int((now - KEEP_M5).timestamp())))
        newest = stored(db, symbol, "M5", 1)[0][0]
        # The ticker alone does not make the chart fresh: the bars have to be there too.
        current = now.timestamp() - newest < 12 * 60
        last_tick = priced_at.timestamp() if is_open and current else newest + 300
        publish(store, target, frames(db, symbol), now, last_tick)
        if not is_open and len(days) <= MAX_DATES and now.timestamp() > newest + 900:
            with db:
                set_meta(db, symbol, "closed", now.isoformat())
    return "ok" if is_open else "market_closed"


def collect(log=None):
    """Every "gmo" target. A failure of one is reported, never raised: the MT4 collection must not depend on GMO."""
    result = {}
    config = load_config()
    deadline = time.monotonic() + BUDGET
    for target in config.targets:
        if target["source_id"] != SOURCE:
            continue
        try:
            result[target["symbol"]] = update(target, EventStore(config.database), deadline=deadline)
        except Exception as error:  # noqa: BLE001
            result[target["symbol"]] = "error"
            if log:
                log("GMO collection failed: %s %s", target["symbol"], type(error).__name__)
    return result


if __name__ == "__main__":
    if sys.argv[1:2] != ["backfill"]:
        raise SystemExit("usage: workflow_gmo.py backfill [SYMBOL ...]")
    for name in sys.argv[2:] or [t["symbol"] for t in load_config().targets if t["source_id"] == SOURCE]:
        backfill(name)
