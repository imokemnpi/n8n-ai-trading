"""Virtual-account rules on hand-made bars, throwaway databases."""
import os
import sys
from contextlib import closing
from datetime import datetime, timedelta, timezone

sys.path.insert(0, "/app")
import workflow_account as acc
import workflow_experience as ex

ACC_DB, EXP_DB = "/tmp/acc-test.sqlite3", "/tmp/exp-test.sqlite3"
for p in (ACC_DB, EXP_DB):
    if os.path.exists(p):
        os.remove(p)
ex.import_user_arrows = lambda path=None: {}  # records are inserted by hand below
T0 = datetime(2026, 11, 30, 0, 0, tzinfo=timezone.utc)  # Monday 09:00 JST


def iso(t):
    return t.strftime("%Y-%m-%dT%H:%M:%SZ")


def bars(frame, rows, start=T0, step=timedelta(minutes=5)):
    return [{"timeframe": frame, "open_time": iso(start + i * step), "is_closed": True,
             "open": o, "high": h, "low": l, "close": c} for i, (o, h, l, c) in enumerate(rows)]


class Store:
    def __init__(self, data):
        self.data = data

    def analysis_context(self, source, chart, symbol, limits):
        return {"bars": self.data.get(symbol, {})}


def flat(n, p=100.0):
    return [(p, p + 0.05, p - 0.05, p)] * n


# USDJPY#: buy @100.00 SL 99.50 TP 101.00. Bar 2 touches 100 (fill), bar 4 reaches 101 -> TP (+2R).
usd = flat(2, 100.3) + [(100.3, 100.3, 99.98, 100.1), (100.1, 100.5, 100.0, 100.4), (100.4, 101.1, 100.3, 101.0)] + flat(10, 101.0)
# GBPUSD#: sell @1.3000 SL 1.3050 TP 1.2900. Fill at bar 0, bar 2 hits SL (-1R).
gbp = [(1.2990, 1.3005, 1.2985, 1.3000), (1.3000, 1.3010, 1.2995, 1.3005), (1.3005, 1.3060, 1.3000, 1.3050)] + flat(10, 1.305)
# GOLD#: buy @3600 SL 3590 TP 3620; bar 1 touches both -> M1 says TP first.
gold = [(3600, 3601, 3599, 3600), (3600, 3621, 3589, 3605)] + flat(10, 3605)
gold_m1 = bars("M1", [(3600, 3621, 3600, 3620), (3620, 3620, 3589, 3590)] + [(3605, 3605, 3605, 3605)] * 3,
               start=T0 + timedelta(minutes=5), step=timedelta(minutes=1))
store = Store({"USDJPY#": {"M5": bars("M5", usd)}, "GBPUSD#": {"M5": bars("M5", gbp)},
               "GOLD#": {"M5": bars("M5", gold), "M1": gold_m1}})

with closing(ex.connection(EXP_DB)) as db, db:
    def arrow(rid, symbol, side, t, price, sl, tp):
        db.execute("INSERT INTO records(id,kind,symbol,side,entry_time,entry_price,rationale,sl,tp,created) VALUES(?,?,?,?,?,?,?,?,?,?)",
                   (rid, "user_arrow", symbol, side, t.isoformat(), price, "test", sl, tp, T0.isoformat()))
    arrow("U-usd", "USDJPY#", "buy", T0, 100.0, 99.5, 101.0)
    arrow("U-usd-2", "USDJPY#", "buy", T0 + timedelta(minutes=20), 101.0, 100.5, 102.0)  # while U-usd may be open
    arrow("U-gbp", "GBPUSD#", "sell", T0, 1.3000, 1.3050, 1.2900)
    arrow("U-gold", "GOLD#", "buy", T0, 3600, 3590, 3620)
    arrow("U-nostop", "USDJPY#", "sell", T0, 100.0, None, 99.0)
    arrow("U-jp", "JP225-DEC26", "buy", T0, 61000, 60800, 61400)
    arrow("U-badstop", "GOLD#", "buy", T0 + timedelta(hours=1), 3605, 3610, 3620)
    arrow("U-never", "GBPUSD#", "buy", T0 + timedelta(minutes=10), 1.2000, 1.1950, 1.2100)  # never touched
    arrow("U-old", "GOLD#", "sell", T0 - timedelta(days=3), 3700, 3710, 3680)  # before the stored bars

acc.load_config = lambda: type("C", (), {"targets": [{"symbol": s, "source_id": "x", "chart_id": "y"} for s in
                                                     ("USDJPY#", "GBPUSD#", "GOLD#", "JP225-DEC26")],
                                         "database": "/tmp/none"})()
now = T0 + timedelta(hours=8)
print("track:", acc.track(ACC_DB, EXP_DB, store=store, now=now))
with closing(acc.connection(ACC_DB)) as db:
    orders = {r["id"]: (r["status"], r["reject_reason"]) for r in db.execute("SELECT * FROM orders")}
    trades = {r["id"]: (r["status"], r["exit_reason"], r["r"]) for r in db.execute("SELECT * FROM trades")}
for k, v in sorted(orders.items()):
    print(" order", k, v)
for k, v in sorted(trades.items()):
    print(" trade", k, v)
assert trades["U-usd"] == ("closed", "tp", 2.0)
assert trades["U-gbp"] == ("closed", "sl", -1.0)
assert trades["U-gold"] == ("closed", "tp_same_bar", 2.0)
assert orders["U-nostop"] == ("rejected", "no_stop")
assert orders["U-jp"] == ("rejected", "symbol_excluded")
assert orders["U-badstop"] == ("rejected", "stop_on_wrong_side")
assert orders["U-never"] == ("expired", None)
assert orders["U-old"] == ("rejected", "out_of_data")
# U-usd-2 placed at +20m @101.0: U-usd closed by TP on the bar ending at +25m; touch at +20m bar -> still open -> rejected
print(" U-usd-2:", orders["U-usd-2"])

# Running again changes nothing.
again = acc.track(ACC_DB, EXP_DB, store=store, now=now)
assert again["filled"] == again["closed"] == again["imported"] == 0, again

# Weekend: a position open on Friday evening is closed at the last close before Sat 05:00 JST.
fri = datetime(2026, 12, 4, 19, 0, tzinfo=timezone.utc)
assert acc.weekend_cutoff(fri) == datetime(2026, 12, 4, 20, 0, tzinfo=timezone.utc)
assert acc.weekend_cutoff(T0) == datetime(2026, 12, 4, 20, 0, tzinfo=timezone.utc)
series = {"M5": [(fri + timedelta(minutes=5 * i), 100, 100.2, 99.9, 100.1) for i in range(20)], "M1": []}
done = acc.walk_exit(series, "buy", fri, 99.0, 102.0, fri + timedelta(hours=2))
print(" weekend:", done)
assert done[2] == "weekend" and done[0] == datetime(2026, 12, 4, 20, 0, tzinfo=timezone.utc)
assert acc.walk_exit(series, "buy", fri, 99.0, 102.0, fri + timedelta(minutes=30)) is None  # before the cutoff: still open

s = acc.summary(ACC_DB)["accounts"]["user"]
print(" summary:", {k: s[k] for k in ("trades", "wins", "losses", "win_rate", "total_r", "max_drawdown_r", "rejected", "expired")})
assert s["trades"] == 3 and s["total_r"] == 3.0
print("ALL OK")
