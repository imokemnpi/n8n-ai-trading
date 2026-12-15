"""Read-only check on copies of the live databases: the replay against the real demo trades, the followed orders,
and the big moves. Run in a throwaway container whose config points at copies of the databases."""
import json
import sqlite3
import sys
from collections import Counter
from contextlib import closing
from datetime import timedelta

sys.path.insert(0, "/app")
import workflow_ai_trade as ai
import workflow_whatif as wi
from fx_analyzer_mcp.bridge import load_config
from market_data import ReadOnlyEventStore, latest_market_data
from workflow_memory import as_time


DATA = load_config().database.parent


def copy(name):
    target = "/tmp/dry-" + name
    with closing(sqlite3.connect(f"file:{DATA}/{name}?mode=ro", uri=True)) as a, closing(sqlite3.connect(target)) as b:
        a.backup(b)
    return target


ACC, EXP = copy("virtual-account.sqlite3"), copy("forecast-memory.sqlite3")
config = load_config()
store = ReadOnlyEventStore(config.database)
targets = {t["symbol"]: t for t in config.targets}
bars = {s: ai.recent_bars(store, targets[s], count=ai.WHATIF_BARS) for s in ai.SYMBOLS}
for s, b in bars.items():
    print(s, len(b), b[0][0], b[-1][0])
now = ai._now()
with closing(ai.connection(ACC)) as db:
    spreads = wi.call_spreads(db)
    same = Counter()
    for t in db.execute("""SELECT t.*, o.price, o.placed_at, o.source_ref, m.entry FROM trades t JOIN orders o ON o.id=t.id
                           LEFT JOIN ai_order_meta m ON m.order_id=t.id WHERE t.account IN ('ai','codex') AND t.status='closed'
                           ORDER BY t.entry_time"""):
        if t["entry"] is None:
            continue
        trader = "claude" if t["account"] == "ai" else "codex"
        placed = as_time(t["placed_at"])
        spread = spreads(trader, t["symbol"], placed)
        got = wi.replay(t["side"], t["entry"], t["price"], t["sl"], t["tp"], placed, bars[t["symbol"]], now, spread)
        match = got["r"] is not None and (got["r"] > 0) == (t["r"] > 0)
        same["no_data" if got["status"] == "no_data" else "match" if match else "differs"] += 1
        if not match:
            print(t["id"], "real", round(t["r"], 2), "replay", got["status"], got["r"], "spread", spread, "nearest", got["nearest"])
    print("replay vs real:", dict(same))
    print("followed orders:", wi.keep_orders(db, ai.TRADERS.values(), now, EXP), "finished:",
          wi.evaluate(lambda s: bars[s], now, EXP))
    for name in ai.TRADERS:
        print(name, json.dumps(wi.totals(wi.rows_of(name, EXP))))
        for i in wi.rows_of(name, EXP):
            print("  ", i["id"], i["origin"], i["symbol"], i["side"], i["status"], i["r"], i["nearest"])
for s in ai.SYMBOLS:
    for m in wi.big_moves(bars[s]):
        print(s, m["direction"], m["start"].astimezone(wi.JST).strftime("%m/%d %H:%M"), "-", m["end"].astimezone(wi.JST).strftime("%m/%d %H:%M"),
              m["from"], "->", m["to"], f"x{m['multiple']}")

if "review" in sys.argv:
    # A real review by each AI on the copies. The last review's marks are dropped so there is something to read.
    with closing(ai.connection(ACC)) as db:
        since = (now - timedelta(days=4)).strftime("%Y%m%dT%H%M%SZ")
        db.execute("DELETE FROM ai_review_marks WHERE record_id>=('CALL:ai-'||?) AND record_id LIKE 'CALL:ai-%'", (since,))
        db.execute("DELETE FROM ai_review_marks WHERE record_id>=('CALL:cx-'||?) AND record_id LIKE 'CALL:cx-%'", (since,))
        db.commit()
        ai.REVIEW_POINTS = 1
        for name, trader in ai.TRADERS.items():
            result = ai.maybe_review(db, now, ACC, EXP, trader)
            print("REVIEW", name, json.dumps(result, ensure_ascii=False))
            row = db.execute("SELECT reply FROM ai_reviews WHERE trader=? ORDER BY started_at DESC LIMIT 1", (name,)).fetchone()
            print(json.dumps(json.loads(row["reply"] or "{}"), ensure_ascii=False, indent=1))
