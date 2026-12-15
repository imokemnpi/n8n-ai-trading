"""What-if replay, storage, support counting and big moves on hand-made bars, throwaway databases (no AI)."""
import json
import os
import sys
from contextlib import closing
from datetime import datetime, timedelta, timezone

sys.path.insert(0, "/app")
import workflow_ai_trade as ai
import workflow_experience as ex
import workflow_whatif as wi

ACC, EXP = "/tmp/wi-acc.sqlite3", "/tmp/wi-exp.sqlite3"
for p in (ACC, EXP):
    if os.path.exists(p):
        os.remove(p)
M5 = timedelta(minutes=5)
T0 = datetime(2026, 12, 8, 0, 0, tzinfo=timezone.utc)  # Tuesday 09:00 JST
done = 0


def ok(name, condition, extra=""):
    global done
    assert condition, f"{name} {extra}"
    done += 1
    print("ok", name)


def series(rows, start=T0):
    return [(start + i * M5, *r) for i, r in enumerate(rows)]


def flat(n, p=100.0):
    return [(p, p + 0.05, p - 0.05, p)] * n


LATER = T0 + timedelta(hours=20)
run = lambda side, entry, price, sl, tp, rows, spread=0.0, now=LATER, hours=6: wi.replay(
    side, entry, price, sl, tp, T0, series(rows), now, spread, hours)

# ---- replay
win = flat(2, 100.5) + [(100.5, 100.5, 99.98, 100.1), (100.1, 101.1, 100.0, 101.0)] + flat(90, 101)
r = run("buy", "limit", 100.0, 99.5, 101.0, win)
ok("buy limit reaches its target", r["status"] == "closed" and r["r"] == 2.0 and r["exit_reason"] == "tp", r)
r = run("buy", "limit", 100.0, 99.5, 101.0, win, spread=0.05)
ok("the spread keeps a barely touched buy limit unfilled", r["status"] == "expired" and r["nearest"] == 0.03, r)
both = flat(2, 100.5) + [(100.5, 100.5, 99.9, 100.1), (100.1, 101.1, 99.4, 100.0)]
ok("both touched in one bar is a loss", run("buy", "limit", 100.0, 99.5, 101.0, both)["r"] == -1.0)
fillbar = flat(2, 100.5) + [(100.5, 101.2, 99.9, 100.4)] + flat(5, 100.4)
r = run("buy", "limit", 100.0, 99.5, 101.0, fillbar, now=T0 + timedelta(hours=1))
ok("the target on a limit's fill bar does not count", r["status"] == "open", r)
r = run("sell", "limit", 100.0, 100.5, 99.0, flat(1, 99.5) + [(99.5, 100.02, 99.5, 99.9), (99.9, 99.9, 98.97, 99.2)], spread=0.05,
        now=T0 + timedelta(hours=1))
ok("a sell needs the ask at its target", r["status"] == "open", r)
r = run("sell", "limit", 100.0, 100.5, 99.0, flat(1, 99.5) + [(99.5, 100.02, 99.5, 99.9), (99.9, 100.46, 99.8, 100)], spread=0.05)
ok("a sell is stopped at the ask", r["r"] == -1.0, r)
r = run("buy", "stop", 101.0, 100.5, 102.0, flat(2) + [(100, 102.2, 100.9, 102.1)])
ok("a stop order can reach its target on its fill bar", r["r"] == 2.0, r)
ok("no fill in 6 hours expires", run("buy", "limit", 90.0, 89.5, 91.0, flat(80))["status"] == "expired")
ok("late bars do not expire an order early", run("buy", "limit", 90.0, 89.5, 91.0, flat(30), now=T0 + timedelta(hours=7))["status"] == "pending")
r = wi.replay("buy", "limit", 100.0, 99.5, 101.0, T0 - timedelta(hours=1), series(win), LATER)
ok("bars that start after the order give no_data", r["status"] == "no_data", r)
friday = datetime(2026, 12, 11, 18, 0, tzinfo=timezone.utc)
r = wi.replay("buy", "limit", 100.0, 99.5, 101.0, friday, series([(100.2, 100.2, 99.9, 100.0)] + flat(30, 100.25), friday),
              friday + timedelta(hours=3))
ok("the weekend closes at the last price", r["exit_reason"] == "weekend" and r["r"] == 0.5, r)

ok("wrong side refused", wi.check("buy", "limit", 100.0, 101.0, 103.0) == "stop_on_wrong_side")
ok("small target refused", wi.check("buy", "limit", 100.0, 99.0, 101.0) == "target_too_close")
ok("passed price refused", wi.check("buy", "limit", 100.0, 99.0, 102.0, 99.9) == "price_passed")

# ---- storage
QUOTES = {"USDJPY#": {"bid": 100.49, "ask": 100.5, "spread": 0.01}, "GOLD#": {"bid": 100.49, "ask": 100.5, "spread": 0.01}}
plan = {"symbol": "USDJPY#", "side": "buy", "entry": "limit", "price": 100.0, "sl": 99.5, "tp": 101.0, "timeframe": "M15",
        "reason": "r", "whyNot": "w", "usedRules": ["AR1", "nope"]}
save = lambda call, at, plans, taken=(): wi.save_plans(plans, "codex", call, at, ["USDJPY#", "GOLD#"], set(taken), QUOTES, {},
                                                       {"AR1"}, EXP)
s = save("cx-1", T0, [plan, {**plan, "symbol": "GOLD#"}, {**plan, "symbol": "GBPUSD#"}], ["GOLD#"])
ok("plans are kept only for skipped, ready symbols", [x["accepted"] for x in s] == [True, False, False], s)
s = save("cx-2", T0 + M5, [plan])
ok("the same plan again is not a second one", s[0]["id"] == "IF:cx-1-p1" and len(wi.rows_of("codex", EXP)) == 1, s)
ok("garbage plans do not raise", wi.save_plans([None, {}, {"symbol": ["x"]} if False else {"symbol": "USDJPY#", "price": "a"}],
                                              "codex", "cx-3", T0, ["USDJPY#"], set(), {}, {}, set(), EXP)[0]["accepted"] is False)
deep = flat(2, 100.5) + [(100.5, 100.5, 99.9, 100.1), (100.1, 101.1, 100.0, 101.0)] + flat(90, 101)
ok("evaluate finishes it", wi.evaluate(lambda sym: series(deep), LATER, EXP) == 1)
row = wi.rows_of("codex", EXP, finished=True)[0]
ok("the stored result", row["r"] == 2.0 and row["weight"] == 0.5 and row["used_rules"] == ["AR1"] and row["repeats"] == 1, row)

# ---- support
def put(i, hours, origin="plan", side="buy", r_=2.0, owner="codex", symbol="USDJPY#"):
    at = T0 + timedelta(hours=hours)
    with closing(ex.connection(EXP)) as db, db:
        db.execute("""INSERT INTO whatifs(id,owner,origin,symbol,side,entry,price,sl,tp,hours,placed_at,status,filled_at,exit_at,r,
                      created,updated) VALUES(?,?,?,?,?,'limit',100,99,102,6,?,'closed',?,?,?,'','')""",
                   (i, owner, origin, symbol, side, at.isoformat(), at.isoformat(), (at + timedelta(hours=1)).isoformat(), r_))
    return i


far = [put(f"IF:f{i}", 24 * (i + 1)) for i in range(6)]
near = [put("IF:n1", 24.5), put("IF:n2", 25)]
with closing(ex.connection(EXP)) as db:
    weight = lambda ids, owner="codex": ex.support_detail(db, ids, owner)["weight"]
    ok("six separate what-ifs make 3", weight(far) == 3.0)
    ok("what-ifs on one move count once", weight([far[0], *near]) == 0.5)
    ok("the same id twice counts once", weight([far[0], far[0]]) == 0.5)
    ok("another owner's what-ifs do not count", weight(far, "claude") == 0)
    ok("hindsight and late orders have no weight", weight([put("IF:m", 200, "missed"), put("IF:l", 300, "late")]) == 0)
with closing(ex.connection(EXP)) as db, db:
    db.execute("""INSERT INTO records(id,kind,symbol,side,entry_time,entry_price,rationale,created,outcome,metrics)
                  VALUES('CT1','codex_trade','USDJPY#','buy',?,100,'','','worked','{}')""", ((T0 + timedelta(hours=24)).isoformat(),))
    ok("a what-if on a traded move adds nothing", ex.support_detail(db, ["CT1", far[0], far[1]], "codex")["weight"] == 1.5)


def review(rules=(), updates=(), owner="codex"):
    return ex.apply_review({"records": [], "forecasts": [], "decisions": ["CALL:a"]},
                           {"newRules": list(rules), "updates": list(updates), "retire": []}, "t", EXP, owner)


rule = lambda text, ids: {"statement": text, "source": "ai", "scope": {"symbol": "USDJPY#"}, "supportIds": ids}
def alone():
    """Evidence carries one adopted rule at a time (test_compare): clear the stage for the next one."""
    with closing(ex.connection(EXP)) as db, db:
        db.execute("UPDATE rules SET status='retired' WHERE status='active'")


a = review([rule("six", far), rule("five", far[:5]), rule("none", ["IF:unknown"]), rule("call", ["CALL:a"])])
ok("six adopt, five wait, unknown is ignored", len(a["added"]) == 3 and len(a["activated"]) == 1 and a["ignored"] == 1, a)
alone()
five = next(r for r in ex.rules_for_review(EXP, "codex") if r["statement"] == "five")
ok("support is shown as a weight", five["support"] == 2.5 and five["support_whatifs"] == 5 and "support_ids" not in five, five)
a = review(updates=[{"ruleId": five["id"], "supportIds": [far[5]], "contradictIds": []}])
ok("the sixth adopts it", a["activated"] == [five["id"]], a)
ok("another owner cannot use them", review([rule("steal", far)], owner="claude")["ignored"] == 1)
json.dumps(ex.rules_for_trade({"USDJPY#"}, EXP, "codex")), ex.summary_markdown(EXP)

# ---- big moves: a quiet day, a steady climb of 12 over 5 hours, a pull-back
quiet = [(100, 100.5, 99.5, 100)] * 300
climb = [(100 + i * 0.2, 100.3 + i * 0.2, 99.9 + i * 0.2, 100.2 + i * 0.2) for i in range(60)]
back = [(112 - i * 0.2, 112.1 - i * 0.2, 111.7 - i * 0.2, 111.8 - i * 0.2) for i in range(30)]
bars = series(quiet + climb + back)
moves = wi.big_moves(bars)
ok("one upward move is found", len(moves) == 1 and moves[0]["direction"] == "up" and moves[0]["multiple"] > 10, moves)
ok("a move still running is not shown", wi.big_moves(series(quiet + climb)) == [])
chart = {"symbol": "USDJPY#", "bars": {}}
mat = wi.move_material([chart], lambda c: bars, [], T0, LATER + timedelta(days=3), [("cx-1", T0, "s")], [])
ok("move material", len(mat) == 1 and mat[0]["decisions_before"][0]["id"] == "CALL:cx-1" and mat[0]["h1_before"], mat)
ok("a shown move is not shown again", wi.move_material([chart], lambda c: bars, mat, None,
                                                       LATER + timedelta(days=3), [], []) == [])
start = datetime.fromisoformat(mat[0]["start"])
climb_at = T0 + 300 * M5
good = {"moveId": mat[0]["id"], "at": (climb_at + 2 * M5).isoformat(), "side": "buy", "entry": "stop", "price": 101.0, "sl": 100.0, "tp": 103.0,
        "reason": "r", "lesson": "lesson A", "scope": {"symbol": "USDJPY#"}}
res = wi.apply_missed([good, {**good, "lesson": "lesson B", "entry": "limit", "price": 99.0, "sl": 98.0, "tp": 101.0},
                       {**good, "lesson": "lesson C", "side": "sell", "entry": "stop", "price": 99.0, "sl": 100.0, "tp": 97.0},
                       {**good, "moveId": "MOVE:x"}, {**good, "at": (T0 - timedelta(days=3)).isoformat()}, {**good, "at": "??"}],
                      mat, "rv1", "codex", lambda s_: bars, lambda *a_: 0.0, LATER + timedelta(days=3), EXP)
ok("a missed plan that works becomes a candidate", res[0]["r"] == 2.0 and res[0]["rule"], res)
ok("one that is never filled does not", res[1]["status"] == "expired" and not res[1].get("rule"), res)
ok("an order against the move is refused", res[2]["reason"] == "against_the_move", res)
ok("bad ones are refused", [x["accepted"] for x in res[2:]] == [False] * 4, res)
got = next(r for r in ex.rules_for_review(EXP, "codex") if r["id"] == res[0]["rule"])
ok("the candidate has no weight yet", got["status"] == "candidate" and got["support"] == 0, got)

late = wi.apply_missed([{**good, "lesson": "lesson D", "at": mat[0]["end"], "entry": "limit", "price": 107.0, "sl": 105.5, "tp": 110.0}],
                       mat, "rv2", "codex", lambda s_: bars + [(bars[-1][0] + (i + 1) * M5, 110, 110.1, 109.9, 110) for i in range(5)],
                       lambda *a_: 0.0, LATER + timedelta(days=3), EXP)
ok("a catch after the move ended is no lesson", late[0]["accepted"] and late[0]["r"] == 2.0 and not late[0].get("rule"), late)
both_moves = lambda shown: wi.move_material([chart], lambda c: bars, shown, None, LATER + timedelta(days=3), [], [])
ok("an earlier move of the same symbol is not lost", len(both_moves([{"symbol": "USDJPY#", "direction": "up",
   "start": (climb_at + timedelta(days=1)).isoformat(), "end": (climb_at + timedelta(days=2)).isoformat()}])) == 1)

# ---- M1 settles the order of events inside one M5 bar
def m1(start, rows):
    return [(start + timedelta(minutes=i), *r) for i, r in enumerate(rows)]


dip = flat(2) + [(99.8, 103.1, 99.7, 102.9)] + flat(3, 102)
inner = m1(T0 + 2 * M5, [(99.8, 100.3, 99.7, 100.3), (100.3, 101.5, 100.2, 101.4), (101.4, 103.1, 101.3, 103), (103, 103, 102.8, 102.9), (102.9, 102.9, 102.9, 102.9)])
go = lambda m=(), **k: wi.replay("buy", "stop", 101.0, 100.0, 103.0, T0, series(dip), T0 + timedelta(hours=1), 0.0, 6, m, **k)
ok("a low before a stop order's fill is a loss without M1", go()["r"] == -1.0)
ok("M1 shows the target came after the fill", go(inner)["r"] == 2.0, go(inner))
ok("M1 bars with a gap are not trusted", go(inner[1:])["r"] == -1.0)
stay = flat(2) + [(99.8, 101.5, 99.7, 101.4)] + flat(3, 101.4)
inner2 = m1(T0 + 2 * M5, [(99.8, 100.3, 99.7, 100.3), (100.3, 101.5, 100.2, 101.4), (101.4, 101.4, 101.3, 101.4)])
r = wi.replay("buy", "stop", 101.0, 100.0, 103.0, T0, series(stay), T0 + timedelta(hours=1), 0.0, 6, inner2)
ok("filled on M1 and still open", r["status"] == "open", r)
r2 = wi.replay("buy", "stop", 101.0, 100.0, 103.0, T0, series(stay), T0 + timedelta(hours=1), 0.0, 6, (), r["filled_at"])
ok("the fill is not judged again without M1", r2["status"] == "open" and r2["filled_at"] == r["filled_at"], r2)

# ---- counterexamples and skips
def rid(text, owner="codex"):
    return next(r for r in ex.rules_for_review(EXP, owner) if r["statement"] == text)


anti = [put(f"IF:a{i}", 24 * (i + 20), r_=-1.0) for i in range(10)]
a = review([{**rule("both sides", far), "contradictIds": anti}])
ok("six for, ten against: a candidate at most, and retired", a["activated"] == [] and len(a["retired"]) == 1, a)
alone()
a = review([{**rule("mixed", far), "contradictIds": anti[:4]}])
ok("3 for against 2 waits", a["added"] and not a["activated"] and rid("mixed")["against"] == 2.0, a)
a = review([{**rule("clear", far), "contradictIds": anti[:3]}])
ok("3 for against 1.5 is adopted", len(a["activated"]) == 1, a)
a = review(updates=[{"ruleId": rid("clear")["id"], "supportIds": [], "contradictIds": far[:1]}])
ok("an id moves from for to against", rid("clear")["support"] == 2.5 and rid("clear")["against"] == 2.0)


def skipped(tag, days, results, rule_id):
    for n, res_ in enumerate(results):
        put(f"IF:{tag}{n}", 24 * (days + n), r_=res_)
        with closing(ex.connection(EXP)) as db, db:
            db.execute("UPDATE whatifs SET used_rules=? WHERE id=?", (json.dumps([rule_id]), f"IF:{tag}{n}"))


alone()
review([rule("careful", far), rule("too careful", far[::-1])])
good_rule, bad_rule = rid("careful")["id"], rid("too careful")["id"]
skipped("g", 40, [-1.0, -1.0, 2.0, -1.0, -1.0, -1.0, -1.0], good_rule)
skipped("b", 60, [2.0, 2.0, -1.0, 2.0, -1.0], bad_rule)
ok("five skips are too few to judge", ex.refresh_rules(EXP) == [])
skipped("c", 70, [2.0], bad_rule)
ok("a rule whose skips cost R is retired, a good one stays", ex.refresh_rules(EXP) == [bad_rule])
ok("its skips are shown", rid("careful")["skips"] == {"plans": 7, "unfilled": 0, "moves": 7, "right": 6, "missed": 1, "r": -4.0}, rid("careful"))

# ---- orders that never filled
with closing(ai.connection(ACC)) as db, db:
    for oid, status, price in (("cx-9-1", "cancelled", 100.0), ("cx-9-2", "expired", 100.0), ("cx-9-3", "filled", 100.0), ("cx-9-4", "rejected", 100.0)):
        db.execute("""INSERT INTO orders(id,account,symbol,side,price,sl,tp,placed_at,expires_at,created,status,source_ref)
                      VALUES(?,'codex','USDJPY#','buy',?,99.5,101,?,?,'',?,'cx-9')""", (oid, price, T0.isoformat(), LATER.isoformat(), status))
        db.execute("INSERT INTO ai_order_meta(order_id,entry) VALUES(?,'limit')", (oid,))
    ok("cancelled and expired orders are followed", wi.keep_orders(db, ai.TRADERS.values(), LATER, EXP) == 2)
    ok("only once", wi.keep_orders(db, ai.TRADERS.values(), LATER, EXP) == 0)
kinds = {i["id"]: i["origin"] for i in wi.rows_of("codex", EXP)}
ok("their kinds", kinds["IF:cx-9-1"] == "order" and kinds["IF:cx-9-2"] == "late")
print(f"{done} passed")
