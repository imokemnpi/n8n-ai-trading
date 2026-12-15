"""What-if results: what the AI traders would have made with the trades they did not take (user request 2026-12-12).

Kept apart from the accounts: nothing here is an order, and no R from here enters an account. Four origins:
  - "plan":   when a trader skips a symbol it writes, at that moment, the order it would have placed (skipPlans).
              Written before the outcome is known, so a filled one counts as half a record for adopting a rule.
  - "order":  its own order that was cancelled before it filled, followed for its normal six hours as if it had stayed
              (also written beforehand: half a record).
  - "late":   its own order that expired, followed for a day. Orders really end after six hours, so: no weight.
  - "missed": an order the reviewer thinks up afterwards for a big move the trader did not catch (missedPlans).
              Hindsight: no weight. If the bars say it really would have worked, its lesson becomes a candidate rule.
The rows live in the experience store (table whatifs); experience.support_detail does the counting.

The replay uses closed M5 bars (bid prices) that open after the order was written, plus the spread seen then:
buys fill at the ask, sells close at the ask. Where one M5 bar does not tell the order of events (stop and target, or
the fill and a level that may have been touched before it), its M1 bars decide while they are still stored; if they do
not, it is a loss, and a target on a limit's fill bar does not count. Unfilled orders end after `hours`;
Saturday 5:00 JST closes whatever is open at the last price. Also finds the big moves (zigzag legs) for the review.
"""
import json
from contextlib import closing
from datetime import timedelta, timezone

import workflow_account as account
import workflow_experience as experience
from workflow_memory import as_time, valid_price

M5 = timedelta(minutes=5)
JST = timezone(timedelta(hours=9))
MAX_PLANS = 3
MIN_REWARD = 1.98         # target at least this many R: 2R, with room for prices rounded to the symbol's digits
ORDER_HOURS, LATE_HOURS = 6, 24
BACKFILL = timedelta(days=4)  # only orders this recent: the stored M5 bars reach back about five trading days
GIVE_UP = timedelta(days=8)
OPEN_STATES = ("pending", "open")
# Big moves: a zigzag leg on M5 bars, ended by a pull-back of TURN_X, at least MOVE_X, both x the usual H1 range.
TURN_X, MOVE_X = 2.0, 4.0
MIN_MOVE_TIME = timedelta(minutes=30)  # shorter ones are whipsaws after a release (12-10 4:15-6:00 JST gave six)
LOOKBACK = 288  # 24 hours of M5 bars before the first leg, for the usual H1 range
MAX_MOVES = 8


def _ceil5(moment):
    floor = moment.replace(second=0, microsecond=0) - timedelta(minutes=moment.minute % 5)
    return floor if floor == moment else floor + M5


def _price(value):
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not valid_price(value) or value <= 0:
        return None
    return float(value)


# ---- one order on the bars -------------------------------------------------------------------

def check(side, entry, price, sl, tp, current=None):
    """None if the order makes sense, else why not. `current`: the price it is compared with (ask for a buy)."""
    if side not in ("buy", "sell") or entry not in ("limit", "stop") or None in (price, sl, tp):
        return "invalid_order"
    reason = account.check_order(side, price, sl, tp)
    if reason:
        return reason
    if abs(tp - price) < MIN_REWARD * abs(price - sl):
        return "target_too_close"
    if current is not None:
        better = price < current if side == "buy" else price > current
        if price == current or better != (entry == "limit"):
            return "price_passed"
    return None


def _minutes(m1, bar):
    """The M1 bars inside an M5 bar, or [] unless they show the same high and low (nothing missing)."""
    inner = [b for b in m1 if bar[0] <= b[0] < bar[0] + M5]
    if inner and abs(max(b[2] for b in inner) - bar[2]) < 1e-9 and abs(min(b[3] for b in inner) - bar[3]) < 1e-9:
        return inner
    return []


def replay(side, entry, price, sl, tp, placed_at, bars, now, spread=0.0, hours=ORDER_HOURS, m1=(), filled_at=None):
    """Follow one order over closed M5 bars (open_time, open, high, low, close), oldest first.

    filled_at: already known to have filled (and survived that bar); goes on from the next bar, so a fill that was
    settled on M1 bars is not judged again after those are gone."""
    buy = side == "buy"
    start = _ceil5(placed_at)
    cutoff = account.weekend_cutoff(placed_at)
    expires = min(placed_at + timedelta(hours=hours), cutoff)
    result = {"status": "pending", "filled_at": None, "exit_at": None, "exit_reason": None, "r": None, "nearest": None}
    if filled_at is not None:
        result.update(status="open", filled_at=filled_at, nearest=0.0)
        start = filled_at - timedelta(minutes=filled_at.minute % 5) + M5
    if not bars:
        return result
    if bars[0][0] > start:
        return {**result, "status": "no_data"}  # the series no longer reaches back to the order: never guess

    def gap(bar):
        """How far the bar stayed from the order's price (<= 0: filled). Buys fill at the ask, sells at the bid."""
        if entry == "limit":
            return bar[3] + spread - price if buy else price - bar[2]
        return price - (bar[2] + spread) if buy else bar[3] - price

    def levels(bar):
        """(stop touched, target touched). A buy closes at the bid, a sell at the ask."""
        return (bar[3] <= sl, bar[2] >= tp) if buy else (bar[2] + spread >= sl, bar[3] + spread <= tp)

    last = None
    for bar in bars:
        if bar[0] < start or bar[0] + M5 > cutoff:
            continue
        if result["status"] == "pending" and bar[0] >= expires:
            break
        hit_sl, hit_tp = levels(bar)
        fills = result["status"] == "pending" and gap(bar) <= 0
        unclear = (hit_sl and hit_tp) or (fills and (hit_tp if entry == "limit" else hit_sl))
        for unit in ((_minutes(m1, bar) if unclear else []) or [bar]):
            just_filled = False
            if result["status"] == "pending":
                away = gap(unit)
                if away > 0:
                    result["nearest"] = round(away if result["nearest"] is None else min(result["nearest"], away), 6)
                    continue
                result.update(status="open", filled_at=unit[0], nearest=0.0)
                just_filled = True
            last = unit[4]
            hit_sl, hit_tp = levels(unit)
            if just_filled and entry == "limit":
                hit_tp = False
            if hit_sl or hit_tp:
                return {**result, "status": "closed", "exit_at": unit[0], "exit_reason": "sl" if hit_sl else "tp",
                        "r": -1.0 if hit_sl else round(abs(tp - price) / abs(price - sl), 3)}
    if result["status"] == "open" and now >= cutoff:
        if last is None:  # filled on the week's last bar: its close is the last price
            last = next((b[4] for b in reversed(bars) if b[0] + M5 <= cutoff), price)
        out = last if buy else last + spread
        return {**result, "status": "closed", "exit_at": cutoff, "exit_reason": "weekend",
                "r": round((out - price if buy else price - out) / abs(price - sl), 3)}
    # Only once the bars themselves reach the end: late data must not turn a fill into an expiry.
    if result["status"] == "pending" and (bars[-1][0] + M5 >= expires or now >= expires + timedelta(days=1)):
        result["status"] = "expired"
    return result


# ---- rows ------------------------------------------------------------------------------------

def _insert(db, row, now):
    return db.execute(
        """INSERT OR IGNORE INTO whatifs(id,owner,origin,call_id,symbol,side,entry,price,sl,tp,timeframe,reason,why_not,
             used_rules,spread,hours,placed_at,status,created,updated)
           VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,'pending',?,?)""",
        (row["id"], row["owner"], row["origin"], row.get("call_id"), row["symbol"], row["side"], row["entry"], row["price"],
         row["sl"], row["tp"], str(row.get("timeframe") or "")[:8], str(row.get("reason") or "")[:1500],
         str(row.get("why_not") or "")[:600], json.dumps(row.get("used_rules") or []), row.get("spread") or 0.0,
         row["hours"], row["placed_at"].isoformat(), now.isoformat(), now.isoformat())).rowcount


def save_plans(plans, owner, call_id, now, ready, taken, quotes, prices, rule_ids=frozenset(), path=None):
    """Store the skip plans of one call. `taken`: symbols it has an order or a position in (those were not skipped)."""
    saved = []
    with experience.LOCK, closing(experience.connection(path)) as db, db:
        for index, item in enumerate([p for p in (plans or []) if isinstance(p, dict)][:MAX_PLANS], 1):
            symbol, side, entry = item.get("symbol"), item.get("side"), item.get("entry")
            price, sl, tp = (_price(item.get(k)) for k in ("price", "sl", "tp"))
            quote = (quotes or {}).get(symbol) or {}
            current = (quote.get("ask") if side == "buy" else quote.get("bid")) \
                or ((prices or {}).get(symbol) or {}).get("price")
            reason = ("not_skipped" if symbol in taken else "market_not_ready" if symbol not in ready
                      else check(side, entry, price, sl, tp, current))
            same = None if reason else db.execute(
                """SELECT id FROM whatifs WHERE owner=? AND origin='plan' AND status IN ('pending','open') AND symbol=?
                   AND side=? AND entry=? AND price=? AND sl=? AND tp=?""",
                (owner, symbol, side, entry, price, sl, tp)).fetchone()
            row_id = f"IF:{call_id}-p{index}"
            if same:  # the same plan again while the first one is still running
                db.execute("UPDATE whatifs SET repeats=repeats+1 WHERE id=?", (same["id"],))
                row_id, reason = same["id"], "same_plan"
            elif reason is None:
                used = [r for r in dict.fromkeys(item.get("usedRules") or []) if isinstance(r, str) and r in rule_ids][:10]
                _insert(db, {"id": row_id, "owner": owner, "origin": "plan", "call_id": call_id, "symbol": symbol,
                             "side": side, "entry": entry, "price": price, "sl": sl, "tp": tp,
                             "timeframe": item.get("timeframe"), "reason": item.get("reason"),
                             "why_not": item.get("whyNot"), "used_rules": used, "spread": quote.get("spread"),
                             "hours": ORDER_HOURS, "placed_at": now}, now)
            saved.append({"id": row_id, "symbol": symbol, "side": side, "entry": entry, "price": price, "sl": sl, "tp": tp,
                          "whyNot": str(item.get("whyNot") or "")[:300],
                          "accepted": reason in (None, "same_plan"), **({"reason": reason} if reason else {})})
    return saved


def call_spreads(db):
    """Returns lookup(trader, symbol, moment): the spread in the trader's last call up to then (0 if none was seen)."""
    cache = {}

    def lookup(trader, symbol, moment):
        row = db.execute("SELECT id, input FROM ai_calls WHERE trader=? AND called_at<=? ORDER BY called_at DESC LIMIT 1",
                         (trader, moment.isoformat())).fetchone()
        if row is None:
            return 0.0
        if row[0] not in cache:
            cache[row[0]] = (json.loads(row[1] or "{}").get("execution") or {}).get("quotes") or {}
        return (cache[row[0]].get(symbol) or {}).get("spread") or 0.0
    return lookup


def keep_orders(db, traders, now, path=None):
    """Copy the traders' orders that ended without a fill (cancelled, expired) so they are followed as if left alone."""
    spreads, added, rows = call_spreads(db), 0, []
    for trader in traders:
        for row in db.execute(
                """SELECT o.*, m.entry, m.timeframe, m.used_rules FROM orders o LEFT JOIN ai_order_meta m ON m.order_id=o.id
                   WHERE o.account=? AND o.status IN ('cancelled','expired') AND o.placed_at>=?""",
                (trader.account, (now - BACKFILL).isoformat())).fetchall():
            placed = as_time(row["placed_at"])
            if placed is None or check(row["side"], row["entry"], _price(row["price"]), _price(row["sl"]),
                                       _price(row["tp"])):
                continue
            late = row["status"] == "expired"
            rows.append({"id": "IF:" + row["id"], "owner": trader.name, "origin": "late" if late else "order",
                         "call_id": row["source_ref"], "symbol": row["symbol"], "side": row["side"], "entry": row["entry"],
                         "price": row["price"], "sl": row["sl"], "tp": row["tp"], "timeframe": row["timeframe"],
                         "reason": row["rationale"], "why_not": "6時間で失効" if late else "約定前に取り消した",
                         "used_rules": json.loads(row["used_rules"] or "[]"),
                         "spread": spreads(trader.name, row["symbol"], placed),
                         "hours": LATE_HOURS if late else ORDER_HOURS, "placed_at": placed})
    if rows:
        with experience.LOCK, closing(experience.connection(path)) as exp, exp:
            for row in rows:
                added += _insert(exp, row, now)
    return added


def _write(db, row_id, done, now):
    db.execute("UPDATE whatifs SET status=?,filled_at=?,exit_at=?,exit_reason=?,r=?,nearest=?,updated=? WHERE id=?",
               (done["status"], done["filled_at"] and done["filled_at"].isoformat(),
                done["exit_at"] and done["exit_at"].isoformat(), done["exit_reason"], done["r"], done["nearest"],
                now.isoformat(), row_id))


def evaluate(load_bars, now, path=None, load_m1=None):
    """Move every unfinished what-if on the bars. load_bars(symbol) -> closed M5 bars, load_m1(symbol) -> M1 bars.
    Returns how many finished; rules whose skips went wrong are retired then (experience.refresh_rules)."""
    finished = 0
    with closing(experience.connection(path)) as db:
        rows = db.execute("SELECT * FROM whatifs WHERE status IN ('pending','open')").fetchall()
    if not rows:
        return 0
    series = {symbol: load_bars(symbol) for symbol in {r["symbol"] for r in rows}}
    minutes = {symbol: load_m1(symbol) if load_m1 else [] for symbol in series}
    with experience.LOCK, closing(experience.connection(path)) as db, db:
        for row in rows:
            placed = as_time(row["placed_at"])
            done = replay(row["side"], row["entry"], row["price"], row["sl"], row["tp"], placed, series[row["symbol"]],
                          now, row["spread"], row["hours"], minutes[row["symbol"]],
                          as_time(row["filled_at"]) if row["status"] == "open" else None)
            if done["status"] in OPEN_STATES and now - placed > GIVE_UP:
                done["status"] = "no_data"
            _write(db, row["id"], done, now)
            finished += done["status"] not in OPEN_STATES
    if finished:
        experience.refresh_rules(path)
    return finished


def view(row):
    item = {k: row[k] for k in ("id", "origin", "call_id", "symbol", "side", "entry", "price", "sl", "tp", "timeframe",
                                "reason", "why_not", "placed_at", "status", "filled_at", "exit_at", "exit_reason", "r",
                                "nearest", "repeats")}
    return {**item, "used_rules": json.loads(row["used_rules"] or "[]"),
            "outcome": experience.trade_outcome(row["r"]) if row["status"] == "closed" else None,
            "weight": experience.whatif_weight(row)}


def rows_of(owner, path=None, finished=False):
    """The owner's what-ifs, oldest first."""
    with closing(experience.connection(path)) as db:
        rows = db.execute("SELECT * FROM whatifs WHERE owner=? ORDER BY placed_at, id", (owner,)).fetchall()
    return [view(r) for r in rows if not finished or r["status"] in ("closed", "expired")]


def totals(items):
    """Counts and R per origin (closed ones only)."""
    out = {}
    for origin in ("plan", "order", "late", "missed"):
        closed = [i for i in items if i["origin"] == origin and i["status"] == "closed"]
        out[origin] = {"all": sum(i["origin"] == origin for i in items), "closed": len(closed),
                       "wins": sum(i["r"] > 0 for i in closed), "losses": sum(i["r"] < 0 for i in closed),
                       "r": round(sum(i["r"] for i in closed), 2)}
    return out


# ---- big moves -------------------------------------------------------------------------------

def _usual_h1(bars):
    """Median high-low per hour over the last 24 trading hours of M5 bars."""
    hours = {}
    for opened, _, high, low, _ in bars[-400:]:
        key = opened.replace(minute=0)
        top, bottom = hours.get(key, (high, low))
        hours[key] = (max(top, high), min(bottom, low))
    sizes = sorted(h - l for h, l in list(hours.values())[-24:])
    return sizes[len(sizes) // 2] if len(sizes) >= 12 else None


def big_moves(bars, since=None):
    """Finished legs of at least MOVE_X usual H1 ranges, oldest first."""
    if len(bars) <= LOOKBACK:
        return []
    usual = _usual_h1(bars[:LOOKBACK])
    if not usual:
        return []
    legs, direction = [], 0  # 1 up, -1 down, 0 not known yet
    low_i = high_i = LOOKBACK
    for i in range(LOOKBACK, len(bars)):
        if bars[i][0].minute == 0:
            usual = _usual_h1(bars[max(0, i - 400):i]) or usual
        high, low = bars[i][2], bars[i][3]
        if direction >= 0 and high >= bars[high_i][2]:
            high_i = i
        if direction <= 0 and low <= bars[low_i][3]:
            low_i = i
        turn = TURN_X * usual
        if direction >= 0 and i > high_i and bars[high_i][2] - low >= turn:
            if direction:
                legs.append((low_i, high_i, 1))
            direction, low_i = -1, i
        elif direction <= 0 and i > low_i and high - bars[low_i][3] >= turn:
            if direction:
                legs.append((high_i, low_i, -1))
            direction, high_i = 1, i
    moves = []
    for a, b, way in legs:
        begin, finish = (bars[a][3], bars[b][2]) if way > 0 else (bars[a][2], bars[b][3])
        usual, size = _usual_h1(bars[max(0, a - 400):a]), abs(finish - begin)
        if not usual or size < MOVE_X * usual or bars[b][0] - bars[a][0] < MIN_MOVE_TIME or (since and bars[a][0] < since):
            continue
        moves.append({"start": bars[a][0], "end": bars[b][0], "from": begin, "to": finish,
                      "direction": "up" if way > 0 else "down", "size": round(size, 6), "usual_h1_range": round(usual, 6),
                      "multiple": round(size / usual, 1)})
    return moves


def _compact(bars, minutes, start, end, limit):
    """Bars as short strings "MM/DD HH:MM open high low close" (JST), built from M5 bars; the newest `limit`."""
    groups = {}
    for opened, open_, high, low, close in bars:
        if not start <= opened < end:
            continue
        of_day = opened.hour * 60 + opened.minute
        key = opened.replace(hour=0, minute=0) + timedelta(minutes=of_day - of_day % minutes)
        if key in groups:
            g = groups[key]
            g[1], g[2], g[3] = max(g[1], high), min(g[2], low), close
        else:
            groups[key] = [open_, high, low, close]
    return [f"{k.astimezone(JST):%m/%d %H:%M} " + " ".join(f"{v:.10g}" for v in groups[k]) for k in sorted(groups)][-limit:]


def _frames_at(chart, moment):
    """The last closed bar of each higher frame at a moment, with its moving averages: the trend as it looked then."""
    out = {}
    for frame, step in (("D1", timedelta(days=1)), ("H4", timedelta(hours=4)), ("H1", timedelta(hours=1))):
        rows = [(as_time(b.get("open_time")), b) for b in chart.get("bars", {}).get(frame, []) if b.get("is_closed") is True]
        rows = [r for r in rows if r[0] is not None and r[0] + step <= moment]
        if rows:
            bar = max(rows, key=lambda r: r[0])[1]
            out[frame] = {k: bar.get(k) for k in ("close", "sma21", "sma75") if valid_price(bar.get(k))}
    return out


def _was_shown(move, symbol, shown):
    """Already given to the reviewer? By time, not by id: a leg's first bar can shift as old bars drop out."""
    for old in shown:
        start, end = as_time(old["start"]), as_time(old["end"])
        if old["symbol"] == symbol and old["direction"] == move["direction"] and \
                min(end, move["end"]) - max(start, move["start"]) > (move["end"] - move["start"]) / 2:
            return True
    return False


def move_material(charts, m5_of, shown, since, until, calls, trades):
    """The big moves not shown to the reviewer yet (at most MAX_MOVES, the biggest; the others stay for the next
    review while their bars are stored), with what the trader decided before and during them and the candles.

    shown: [{symbol, direction, start, end}]; calls: (id, moment, summary) oldest first; trades: the trader's own."""
    def said(call):
        return {"id": "CALL:" + call[0], "at_jst": f"{call[1].astimezone(JST):%m/%d %H:%M}", "summary": call[2]}

    out = []
    for chart in charts:
        symbol, bars = chart["symbol"], m5_of(chart)
        for move in big_moves(bars, since):
            start, end = move["start"], move["end"]
            if start > until or _was_shown(move, symbol, shown):
                continue
            side = "buy" if move["direction"] == "up" else "sell"
            taken = [t for t in trades if t["symbol"] == symbol and t["side"] == side
                     and (as_time(t["entry_time"]) or end) <= end and (as_time(t.get("exit_time")) or end) >= start]
            out.append({"id": f"MOVE:{symbol}:{start:%Y%m%dT%H%MZ}", "symbol": symbol,
                        **{k: move[k] for k in ("direction", "from", "to", "size", "usual_h1_range", "multiple")},
                        "start": start.isoformat(), "end": end.isoformat(),
                        "start_jst": f"{start.astimezone(JST):%m/%d %H:%M}", "end_jst": f"{end.astimezone(JST):%m/%d %H:%M}",
                        "trader_trades_in_it": [{"id": t["id"], "r": t["r"]} for t in taken],
                        "decisions_before": [said(c) for c in calls if c[1] <= start][-2:],
                        "decisions_during": [said(c) for c in calls if start < c[1] <= end][:4],
                        "frames_at_start": _frames_at(chart, start),
                        "h1_before": _compact(bars, 60, start - timedelta(hours=30), start, 24),
                        "m15_from_3h_before_to_end": _compact(bars, 15, start - timedelta(hours=3), end + M5, 72)})
    out.sort(key=lambda m: -m["multiple"])
    return sorted(out[:MAX_MOVES], key=lambda m: m["start"])


def apply_missed(plans, moves, review_id, owner, bars_of, spread_of, now, path=None):
    """Replay the reviewer's after-the-fact orders. Keeps each one; a lesson whose order goes with the move and really
    would have caught it (filled and at its target before the move ended) becomes a candidate rule (experience.add_candidate). Returns what happened to each."""
    known, out = {m["id"]: m for m in moves}, []
    for index, item in enumerate([p for p in (plans or []) if isinstance(p, dict)][:MAX_MOVES], 1):
        move, at = known.get(item.get("moveId")), as_time(item.get("at"))
        result = {"moveId": item.get("moveId"), "accepted": False}
        out.append(result)
        if move is None or at is None:
            result["reason"] = "unknown_move_or_time"
            continue
        symbol, side, entry = move["symbol"], item.get("side"), item.get("entry")
        price, sl, tp = (_price(item.get(k)) for k in ("price", "sl", "tp"))
        ended = as_time(move["end"])
        if side != ("buy" if move["direction"] == "up" else "sell"):
            result["reason"] = "against_the_move"
            continue
        if not as_time(move["start"]) - timedelta(hours=6) <= at <= ended:
            result["reason"] = "outside_move"
            continue
        bars, spread = bars_of(symbol), spread_of(owner, symbol, at) or 0.0
        past = [b for b in bars if b[0] + M5 <= at]
        current = past[-1][4] + (spread if side == "buy" else 0.0) if past else None
        reason = "no_data" if current is None else check(side, entry, price, sl, tp, current)
        if reason:
            result["reason"] = reason
            continue
        done = replay(side, entry, price, sl, tp, at, bars, now, spread)
        row_id = f"IF:{review_id}-m{index}"
        with experience.LOCK, closing(experience.connection(path)) as db, db:
            _insert(db, {"id": row_id, "owner": owner, "origin": "missed", "call_id": move["id"], "symbol": symbol,
                         "side": side, "entry": entry, "price": price, "sl": sl, "tp": tp, "reason": item.get("reason"),
                         "why_not": item.get("lesson"), "spread": spread, "hours": ORDER_HOURS, "placed_at": at}, now)
            _write(db, row_id, done, now)
        result.update(accepted=True, id=row_id, status=done["status"], r=done["r"])
        if done["status"] == "closed" and done["exit_reason"] == "tp" and done["exit_at"] <= ended:
            result["rule"] = experience.add_candidate(item.get("lesson"), item.get("scope"), [row_id], path, owner)
    return out
