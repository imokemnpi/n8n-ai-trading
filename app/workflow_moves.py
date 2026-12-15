"""Short, sharp market moves (economic releases and the like) for a Discord notice. User request 2026-12-06.

It replaces the unfinished hourly "market alerts" idea (fx_analyzer_mcp.market_alerts: M15/H1/H4 range breaks, only
the newest bar of each hour, never sent anywhere). The 5-minute n8n flow calls POST /market-moves/check right after the
collection; every closed M5 bar since the last check is looked at, so nothing is skipped and nothing is late by more
than one collection. No AI.

A bar counts as a sharp move when, against the median high-low of the LOOKBACK bars before it ("normal size"):
  - "spike": its own high-low is at least RANGE_X times the normal size, or
  - "surge": the move over WINDOW consecutive bars (close of the last minus open of the first) is at least MOVE_X times.
These two are the short-term "急変アラート". A third kind, "trend" ("大きな値動き", user request 2026-12-11, after a
steady one-hour climb on 12-11 16-17 JST reached 8-10x over the hour but never more than about 4x in 15 minutes):
  - "trend": the move over TREND_WINDOW consecutive bars (one hour) is at least TREND_X times.
A short-term notice keeps COOLDOWN from the last short-term notice of the symbol; a trend notice keeps TREND_COOLDOWN
from the last notice of either kind (the hour after a release is already announced). The first check after a start only remembers
where it is (no old bars are announced); after a gap (data down), only the last MAX_BACKLOG bars are looked at.
Records go to fx-market-alerts.sqlite3 (tables move_state, market_moves) next to the market database.
"""
import json
import sqlite3
from contextlib import closing
from datetime import datetime, timedelta, timezone
from statistics import median

from fx_analyzer_mcp.bridge import load_config
from market_data import latest_market_data
from workflow_memory import as_time, valid_price

# Tuned on 2026-11-30..12-05 (about 10 notices a week over the four charts: the US jobs report on 12-04 22:30 at
# 14-17x, the sharp USDJPY drops of 12-02, the Tokyo open on JP225). 8 hours / 4x-5x gave about 7 a day: the quiet
# Asian hours made ordinary moves look big.
LOOKBACK = 288         # 24 hours of M5 bars make the normal size
RANGE_X = 6.0
MOVE_X = 8.0
WINDOW = 3             # 15 minutes
COOLDOWN = timedelta(minutes=30)
# 2026-12-11, checked on 12-04..12-11 (four charts): 1 hour at 8x gave about 20 a week before cooldowns, and caught
# GBPUSD (9.6x) and GOLD (8.4x) on 12-11 16-17 JST; 7x gave 33, 9x only 15.
TREND_WINDOW = 12      # 1 hour
TREND_X = 8.0
TREND_COOLDOWN = timedelta(minutes=60)
SHORT_KINDS = ("spike", "surge")
MAX_BACKLOG = 6
M5 = timedelta(minutes=5)
JST = timezone(timedelta(hours=9))

SCHEMA = """
CREATE TABLE IF NOT EXISTS move_state(symbol TEXT PRIMARY KEY, last_bar TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS market_moves(
  id INTEGER PRIMARY KEY AUTOINCREMENT, symbol TEXT NOT NULL, bar_open_at TEXT NOT NULL, kind TEXT NOT NULL,
  payload TEXT NOT NULL, created_at TEXT NOT NULL, UNIQUE(symbol, bar_open_at, kind));
"""


def db_path():
    return load_config().database.parent / "fx-market-alerts.sqlite3"


def closed_m5(chart):
    """Closed M5 bars, oldest first, as (open_time, open, high, low, close)."""
    rows = []
    for bar in chart.get("bars", {}).get("M5", []):
        opened = as_time(bar.get("open_time"))
        values = [bar.get(key) for key in ("open", "high", "low", "close")]
        if opened is None or bar.get("is_closed") is not True or not all(valid_price(v) for v in values):
            continue
        if not values[2] <= min(values[0], values[3]) or not values[1] >= max(values[0], values[3]):
            continue
        rows.append((opened, *values))
    rows.sort()
    unique = []
    for row in rows:
        if unique and unique[-1][0] == row[0]:
            unique[-1] = row
        else:
            unique.append(row)
    return unique


def judge(bars, index):
    """The sharp move ending at bars[index], or None."""
    if index < LOOKBACK:
        return None
    normal = median(row[2] - row[3] for row in bars[index - LOOKBACK:index])
    if normal <= 0:
        return None
    opened, open_, high, low, close = bars[index]
    found = None
    if high - low >= RANGE_X * normal:
        found = {"kind": "spike", "direction": "up" if close >= open_ else "down", "size": high - low,
                 "from": open_, "to": close, "high": high, "low": low}
    first = index - WINDOW + 1
    consecutive = all(bars[i + 1][0] - bars[i][0] == M5 for i in range(first, index))
    if consecutive:
        move = close - bars[first][1]
        if abs(move) >= MOVE_X * normal and (found is None or abs(move) > found["size"]):
            window = bars[first:index + 1]
            found = {"kind": "surge", "direction": "up" if move > 0 else "down", "size": abs(move),
                     "from": bars[first][1], "to": close, "high": max(r[2] for r in window),
                     "low": min(r[3] for r in window), "since": bars[first][0].isoformat()}
    if found:
        found.update(bar_open_at=opened.isoformat(), normal=normal, multiple=round(found["size"] / normal, 1))
    return found


def judge_trend(bars, index):
    """The one-hour move ending at bars[index] ("大きな値動き"), or None."""
    first = index - TREND_WINDOW + 1
    if index < LOOKBACK or first < 0:
        return None
    if not all(bars[i + 1][0] - bars[i][0] == M5 for i in range(first, index)):
        return None
    normal = median(row[2] - row[3] for row in bars[index - LOOKBACK:index])
    if normal <= 0:
        return None
    move = bars[index][4] - bars[first][1]
    if abs(move) < TREND_X * normal:
        return None
    window = bars[first:index + 1]
    return {"kind": "trend", "direction": "up" if move > 0 else "down", "size": abs(move),
            "from": bars[first][1], "to": bars[index][4], "high": max(r[2] for r in window),
            "low": min(r[3] for r in window), "since": bars[first][0].isoformat(),
            "bar_open_at": bars[index][0].isoformat(), "normal": normal, "multiple": round(abs(move) / normal, 1)}


def _digits(value):
    text = repr(float(value))
    return min(len(text.split(".")[1]), 5) if "." in text else 0


def message(symbol, move):
    """One Japanese line for Discord."""
    at = datetime.fromisoformat(move["bar_open_at"]).astimezone(JST)
    end = at + M5
    start = datetime.fromisoformat(move["since"]).astimezone(JST) if move.get("since") else at
    digits = max(_digits(move["from"]), _digits(move["to"]), 2 if move["from"] > 100 else 3)
    arrow = "↑" if move["direction"] == "up" else "↓"
    label, what = {"spike": ("⚡急変アラート", "5分で急に動いた"),
                   "surge": ("⚡急変アラート", "15分で急に動いた"),
                   "trend": ("🌊大きな値動き", "1時間で大きく動いた")}[move["kind"]]
    return (f"{label} {arrow} **{symbol}** {start:%m/%d %H:%M}–{end:%H:%M} JST {what}："
            f"{move['from']:.{digits}f} → {move['to']:.{digits}f}（値幅 {move['size']:.{digits}f}、ふだんの {move['multiple']}倍）")


def check(now=None, path=None, data=None):
    """Look at every closed M5 bar since the last check. Returns the new moves and the Discord text ('' if none)."""
    now = now or datetime.now(timezone.utc)
    data = data or latest_market_data(for_analysis=True)
    found, notes = [], []
    with closing(sqlite3.connect(path or db_path(), timeout=10)) as db, db:
        db.executescript(SCHEMA)
        for chart in data.get("charts", []):
            symbol = chart.get("symbol")
            if chart.get("freshness") != "ready" or not isinstance(symbol, str):
                continue
            bars = closed_m5(chart)
            if not bars:
                continue
            row = db.execute("SELECT last_bar FROM move_state WHERE symbol=?", (symbol,)).fetchone()
            last = as_time(row[0]) if row else None
            newest = bars[-1][0]
            start = len(bars) if last is None else next((i for i, b in enumerate(bars) if b[0] > last), len(bars))
            start = max(start, len(bars) - MAX_BACKLOG)
            marks = ",".join("?" * len(SHORT_KINDS))
            last_short = db.execute(f"SELECT MAX(bar_open_at) FROM market_moves WHERE symbol=? AND kind IN ({marks})",
                                    (symbol, *SHORT_KINDS)).fetchone()[0]
            last_any = db.execute("SELECT MAX(bar_open_at) FROM market_moves WHERE symbol=?", (symbol,)).fetchone()[0]
            last_short = as_time(last_short) if last_short else None
            last_any = as_time(last_any) if last_any else None
            for index in range(start, len(bars)):
                opened = bars[index][0]
                move = judge(bars, index)
                if move is not None and last_short and opened < last_short + COOLDOWN:
                    move = None
                if move is None:
                    move = judge_trend(bars, index)
                    if move is not None and last_any and opened < last_any + TREND_COOLDOWN:
                        move = None
                if move is None:
                    continue
                move["symbol"] = symbol
                db.execute("INSERT OR IGNORE INTO market_moves(symbol,bar_open_at,kind,payload,created_at) VALUES(?,?,?,?,?)",
                           (symbol, move["bar_open_at"], move["kind"], json.dumps(move), now.isoformat()))
                found.append(move)
                notes.append(message(symbol, move))
                last_any = opened
                if move["kind"] in SHORT_KINDS:
                    last_short = opened
            db.execute("INSERT INTO move_state(symbol,last_bar) VALUES(?,?) ON CONFLICT(symbol) DO UPDATE SET "
                       "last_bar=excluded.last_bar", (symbol, newest.isoformat()))
    return {"at": now.isoformat(), "moves": found, "count": len(found), "message": "\n".join(notes)}


def recent(limit=50, path=None):
    """The latest recorded moves, newest first (for the page or a look by hand)."""
    try:
        with closing(sqlite3.connect(path or db_path(), timeout=10)) as db:
            db.executescript(SCHEMA)
            return [json.loads(r[0]) for r in db.execute(
                "SELECT payload FROM market_moves ORDER BY bar_open_at DESC LIMIT ?", (limit,))]
    except sqlite3.Error:
        return []
