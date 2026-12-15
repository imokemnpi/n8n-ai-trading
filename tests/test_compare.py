"""workflow_compare, the 2R check and evidence counted once, on hand-made bars and temporary databases (no AI)."""
import sys
import tempfile
from contextlib import closing
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, "/app")
import workflow_ai_trade as ai
import workflow_compare as co
import workflow_experience as ex

tmp = Path(tempfile.mkdtemp())
ACC, EXP = tmp / "a.sqlite3", tmp / "e.sqlite3"
T0 = datetime(2026, 12, 14, 1, 0, tzinfo=timezone.utc)
count = 0


def ok(name, condition, extra=""):
    global count
    assert condition, f"{name} {extra}"
    count += 1
    print("ok", name)


def order(symbol="GOLD#", side="buy", entry="limit", price=100.0, sl=99.0, tp=102.0):
    return {"symbol": symbol, "side": side, "entry": entry, "price": price, "sl": sl, "tp": tp}


def applied(orders=(), skips=()):
    return {"orders": [{**o, "accepted": True} for o in orders], "skipPlans": [{**o, "accepted": True} for o in skips]}


PRICES = {s: {"price": 101.0} for s in ai.SYMBOLS}
CMP, TRI = {"id": "R1", "mode": "compare"}, {"id": "R1", "mode": "trial"}


def save(tests, rule=CMP, call="c1", now=T0, busy=(), **done):
    return co.save(tests, rule, "claude", call, now, applied(**done), list(ai.SYMBOLS), set(busy), {}, PRICES, EXP)


def test(act="order", same=False, **kw):
    return {**order(**kw), "act": act, "same": same, "why": "w"}


def bars(*rows, start=T0):
    """(high, low) per M5 bar."""
    return [(start + timedelta(minutes=5 * i), (h + l) / 2, h, l, (h + l) / 2) for i, (h, l) in enumerate(rows)]


# ---- what is stored
r = save([test(same=True), test(symbol="USDJPY#", price=100.5, sl=99.5, tp=102.5), test(symbol="GBPUSD#", act="skip", price=0, sl=0, tp=0),
          test(symbol="EURUSD#")], orders=[order(), order("USDJPY#"), order("GBPUSD#")])
ok("same / moved / skipped / unknown symbol", [(x["accepted"], x.get("changed")) for x in r] == [(True, False), (True, True), (True, True), (False, None)], r)
ok("a target under 2R is refused", save([test(tp=101.5)], call="c2", orders=[order()])[0]["reason"] == "target_too_close")
ok("a symbol with a position is no scene", save([test()], call="c2", busy=["GOLD#"])[0]["reason"] == "no_scene")
ok("a refused real order is no scene", co.save([test()], CMP, "claude", "c2", T0, {"orders": [{**order(), "accepted": False}]},
                                               list(ai.SYMBOLS), set(), {}, PRICES, EXP)[0]["reason"] == "no_scene")
ok("skip against skip without a plan changes nothing", save([test("skip", price=0, sl=0, tp=0)], call="c3", skips=[order()])[0]["changed"] is False)

# ---- the results: GOLD falls to 100 and is stopped; USDJPY's deeper entry wins
fall = bars((101, 100.4), (100.6, 99.9), (100, 98.9), *[(100, 99.2)] * 80)
n = co.evaluate(lambda s: fall, T0 + timedelta(hours=7), EXP)
s = co.stats("R1", "compare", EXP)
ok("order against order, order against skip", n == 2 and s["scenes"] == 2 and s["seen"] == 4, s)
ok("an avoided loss is +1R", s["old_r"] == -2.0 and s["new_r"] == -1.0 and s["r"] == 1.0 and s["better"] == 1, s)

# ---- one per move and symbol
late = T0 + timedelta(hours=2)
save([test("skip", price=0, sl=0, tp=0, symbol="GBPUSD#")], call="d1", now=late, orders=[order("GBPUSD#")])
again = bars((101, 100.4), (100.6, 99.9), (100, 98.9), *[(100, 99.2)] * 80, start=late)
co.evaluate(lambda s: again, late + timedelta(hours=7), EXP)
ok("the same move again does not count", co.stats("R1", "compare", EXP)["scenes"] == 2)
far = T0 + timedelta(hours=30)
save([test("skip", price=98, sl=97, tp=100.0, symbol="GBPUSD#"), test(price=90, sl=89, tp=92.0)], call="d2", now=far, skips=[order("GBPUSD#"), order(price=90.5, sl=89, tp=94)])
far_bars = bars((101, 100.4), (100.6, 99.9), (100, 97.9), (100.1, 98.2), *[(100, 99.2)] * 80, start=far)
co.evaluate(lambda s: far_bars[:1], far + timedelta(minutes=10), EXP)
ok("still running", co.stats("R1", "compare", EXP)["waiting"] == 2)
co.evaluate(lambda s: far_bars, far + timedelta(hours=7), EXP)
s = co.stats("R1", "compare", EXP)
ok("skip against skip compares the places; unfilled scenes do not count", s["scenes"] == 3 and s["new_r"] == 1.0 and s["old_r"] == -3.0, s)
ok("shown to the meeting", len(co.examples("R1", "compare", EXP)) == 3)

# ---- on trial the roles turn: the real order is the new way
save([test("skip", price=0, sl=0, tp=0)], TRI, "t1", orders=[order()])
co.evaluate(lambda s: fall, T0 + timedelta(hours=7), EXP)
s = co.stats("R1", "trial", EXP)
ok("trial: the order is the new way", s["new_r"] == -1.0 and s["old_r"] == 0.0, s)
ok("bars that do not reach back are never guessed", (save([test("skip", price=0, sl=0, tp=0)], TRI, "t2", now=T0 - timedelta(days=2), orders=[order()]),
   co.evaluate(lambda s: fall, T0, EXP), co.stats("R1", "trial", EXP)["scenes"])[2] == 1)

# ---- the server enforces the target
with closing(ai.connection(ACC)) as db:
    def placed(**kw):
        item = {**order(), "timeframe": "M5", "reason": "r", "usedRules": [], **kw}
        got = ai.apply_reply(db, {"orders": [item]}, "x" + str(kw), ["GOLD#"], T0, prices=PRICES)["orders"][0]
        db.execute("DELETE FROM orders")
        return got["accepted"], got.get("reason")
    ok("2R is fine, rounding too", placed()[0] and placed(tp=101.985)[0])
    ok("under 2R is refused", placed(tp=101.9) == (False, "target_too_close"), placed(tp=101.9))
    ok("no target is refused", placed(tp=None) == (False, "no_target"))
    ok("no change under way: nothing is kept", ai.keep_rule_tests(db, {}, None, "c", {}, [], T0, ai.TRADERS["claude"], PRICES, EXP) == [])

# ---- evidence counts once
with closing(ex.connection(EXP)) as db, db:
    def record(i, hours, side="buy"):
        at = T0 + timedelta(hours=hours)
        db.execute("INSERT INTO records(id,kind,symbol,side,entry_time,entry_price,rationale,created,outcome,metrics) VALUES(?,'ai_trade','GOLD#',?,?,1,'r','x','failed','{}')",
                   (i, side, at.isoformat()))
    for i, h in (("A", 0), ("B", 1), ("C", 10), ("D", 20), ("E", 30), ("F", 40), ("G", 50)):
        record(i, h)
    record("S", 0, "sell")
    w = lambda ids: ex.support_detail(db, ids, "claude")["weight"]
    ok("re-entries on one move are one", w(["A", "B"]) == 1 and w(["A", "B", "C"]) == 2 and w(["A", "S"]) == 2)


def review(**out):
    material = {"records": [{"id": i, "kind": "ai_trade"} for i in "ABCDEFGS"], "forecasts": []}
    return ex.apply_review(material, out, path=EXP, owner="claude")


rule = lambda t, ids: {"statement": t, "source": "ai", "scope": {}, "supportIds": list(ids), "contradictIds": []}
get = lambda t: next(r for r in ex.rules_for_review(EXP, "claude") if r["statement"] == t)
review(newRules=[rule("big", "ACDEF"), rule("small", "ACD"), rule("own", "AGS")])
ok("the same losses adopt one rule", (get("big")["status"], get("small")["status"]) == ("active", "candidate"))
ok("shown", get("small")["support"] == 0 and get("small")["support_shared"] == 3 and get("own")["support"] == 2, get("own"))
with closing(ex.connection(EXP)) as db, db:
    db.execute("UPDATE rules SET status='active' WHERE statement='small'")
ex.refresh_rules(EXP)
ok("an adopted double goes back to the candidates, the bigger stays", (get("big")["status"], get("small")["status"]) == ("active", "candidate"))
review(retire=[{"ruleId": get("big")["id"], "reason": "r"}], updates=[{"ruleId": get("small")["id"], "supportIds": [], "contradictIds": []}])
review(updates=[{"ruleId": get("small")["id"], "supportIds": [], "contradictIds": []}])
ok("its evidence is free again once the other is gone", get("small")["status"] == "active", get("small"))

# ---- the numbers the server counts for the traders
def chart(step, lows):
    return [{"open_time": (T0 + timedelta(minutes=step * i)).isoformat(), "open": l + 1, "high": l + 2, "low": l, "close": l + 1,
             "is_closed": i < len(lows) - 1} for i, l in enumerate(lows)]


lows = [100.0] * 15 + [99.0, 100.0, 100.0, 98.0, 100.0, 100.0, 50.0]
m = ai.measures([{"symbol": "GOLD#", "bars": {"H1": chart(60, lows), "M15": chart(15, lows)}}, {"symbol": "USDJPY#", "bars": {}}])
ok("average range and swings of closed bars only, newest first", m["GOLD#"]["H1_average_range_10"] == 2.0
   and [x["price"] for x in m["GOLD#"]["M15_swing_lows"]] == [98.0, 99.0] and m["USDJPY#"] == {}, m)
print(count, "passed")
