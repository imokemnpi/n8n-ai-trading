"""workflow_meeting with a fake runner, on temporary databases: python test_meeting.py (inside the image)."""
import json
import sys
import tempfile
from contextlib import closing
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, "/app")
import workflow_ai_trade as ai
import workflow_experience as ex
import workflow_meeting as mt

tmp = Path(tempfile.mkdtemp())
ACC, EXP = tmp / "a.sqlite3", tmp / "e.sqlite3"
SAT = datetime(2026, 12, 18, 23, 8, tzinfo=timezone.utc)  # Saturday 12/19 8:08 JST
mt.RETRY_WAIT = 0
count = 0


def ok(name, condition, extra=""):
    global count
    assert condition, f"{name} {extra}"
    count += 1
    print("ok", name)


def trades(account, first, results, tag):
    with closing(ai.connection(ACC)) as db, db:
        for i, r in enumerate(results):
            at = first + timedelta(hours=i)
            db.execute("INSERT INTO orders(id,account,symbol,side,price,sl,tp,placed_at,expires_at,created,status) "
                       "VALUES(?,?,'GOLD#','buy',1,0,3,?,?,?,'filled')", (f"{tag}{i}", account, at.isoformat(), at.isoformat(), at.isoformat()))
            db.execute("INSERT INTO trades(id,account,symbol,side,entry_time,entry_price,sl,tp,status,exit_time,r) "
                       "VALUES(?,?,'GOLD#','buy',?,1,0,3,'closed',?,?)",
                       (f"{tag}{i}", account, at.isoformat(), (at + timedelta(minutes=30)).isoformat(), r))


class Fake:
    def __init__(self, **answers):
        self.answers, self.calls = answers, []

    def __call__(self, payload, route):
        assert route == "/ai-meeting"
        json.dumps(payload, ensure_ascii=False)
        self.calls.append((payload["trader"], payload["task"], payload["material"]))
        answer = self.answers[payload["trader"] + "_" + payload["task"]]
        answer = answer.pop(0) if isinstance(answer, list) else answer
        if isinstance(answer, Exception):
            raise answer
        return answer


def say(change="", replaces="", borrow=()):
    return {"change": change, "why": "w", "expected": "e", "replaces": replaces, "borrow": list(borrow)}


YES, NO = {"verdict": "approve", "comment": "ok"}, {"verdict": "reject", "comment": "no"}


def rules(name):
    with closing(ai.connection(ACC)) as db:
        return [(r["text"], r["status"]) for r in db.execute("SELECT * FROM ai_meeting_rules WHERE trader=? ORDER BY adopted_at", (name,))]


def meet(week, fake):
    return mt.hold(ACC, EXP, SAT + timedelta(weeks=week), fake)


def text(res):
    assert all(0 < len(m) <= 2000 for m in res["messages"])
    return "\n".join(res["messages"])


trades("ai", SAT - timedelta(days=4), [-1.0] * 6, "a")
trades("codex", SAT - timedelta(days=4), [2.0, -1.0] * 6, "c")
lesson = ex.add_candidate("codex lesson", {"symbol": "GOLD#"}, [], EXP, "codex")

def scenes(rule_id, phase, diffs, start):
    """Finished scenes of a rule, one per move: the old way skipped, the new way made `diff`."""
    with closing(ex.connection(EXP)) as db, db:
        for n, diff in enumerate(diffs):
            at = start + timedelta(hours=5 * n)
            plan = {"act": "order", "side": "buy", "entry": "limit", "price": 1, "sl": 0, "tp": 3, "done": {"status": "closed", "r": diff}}
            db.execute("INSERT INTO rule_scenes VALUES(?,?,?,?,?,?,?,0,1,?,?,'w','closed',?,?,?)",
                       (f"RS:{rule_id}{phase}{start:%m%d}{n}", rule_id, "x", phase, "c", "GOLD#", at.isoformat(), json.dumps({"act": "skip"}),
                        json.dumps(plan), diff, (at + timedelta(hours=4)).isoformat(), at.isoformat()))


def in_force(name):
    with closing(ai.connection(ACC)) as db:
        return [r["text"] for r in ai.meeting_rules(db, ai.TRADERS[name])], (ai.rule_test(db, ai.TRADERS[name]) or {}).get("mode")


W = lambda week: SAT + timedelta(weeks=week)
# ---- week 0: Claude's is approved, Codex's refused twice
f = Fake(claude_propose=say("rule A", borrow=[lesson, "nope"]), codex_check=YES, codex_propose=[say("rule X"), say("rule X2")], claude_check=[NO, NO])
res = meet(0, f)
ok("the other AI checks", [c[:2] for c in f.calls] == [("claude", "propose"), ("codex", "check"), ("codex", "propose"),
                                                       ("claude", "check"), ("codex", "propose"), ("claude", "check")], f.calls)
ok("approved: compared first, not in force", rules("claude") == [("rule A", "compare")] and in_force("claude") == ([], "compare"), in_force("claude"))
ok("refused twice is dropped", rules("codex") == [])
ok("the refusal is shown to the proposer", f.calls[4][2]["refused"]["check"]["comment"] == "no")
mine = ex.rules_for_review(EXP, "claude")
ok("a borrowed lesson is a candidate without weight", [(r["statement"], r["status"], r["support"]) for r in mine] == [("codex lesson", "candidate", 0.0)], mine)
ok("the report", "rule A" in text(res) and "反対" in text(res) and "今週 6戦0勝 -6.0R" in text(res) and "Codexの案2" in text(res), text(res))
print(text(res))
ok("once a week", meet(0, Fake())["messages"] == [])

# ---- compared: no second change; not enough scenes yet
A = "MR-20261219-claude"
scenes(A, "compare", [2.0, -1.0, 2.0], W(0) + timedelta(days=2))
f = Fake(claude_propose=say("rule B"), codex_propose=say())
res = meet(1, f)
ok("no second change meanwhile", rules("claude") == [("rule A", "compare")] and "3/10場面" in text(res), text(res))
ok("the trader gets the scenes", f.calls[0][2]["trialRunning"] is True and len(f.calls[0][2]["trial"]["scenes"]) == 3)
# ---- ten scenes, better: traded on the demo account
scenes(A, "compare", [2.0, -1.0, -1.0, 2.0, -1.0, -1.0, 2.0], W(1) + timedelta(days=2))
res = meet(2, Fake(claude_propose=say("rule B"), codex_propose=say()))
ok("better over ten scenes: on trial and in force", rules("claude") == [("rule A", "trial")] and in_force("claude") == (["rule A"], "trial"))
ok("told", "次はデモ取引で試す" in text(res) and "差 +5.0R" in text(res), text(res))
print(res["messages"][0])
# ---- trial: scenes alone are not enough, it must have traded
scenes(A, "trial", [2.0, -1.0] * 5, W(2) + timedelta(days=1))
trades("ai", W(2) + timedelta(days=2), [2.0, -1.0, -1.0], "b")
ok("three trades: goes on", meet(3, Fake(claude_propose=say(), codex_propose=say()))["status"] == "ok" and rules("claude") == [("rule A", "trial")])
trades("ai", W(3) + timedelta(days=2), [2.0, -1.0], "d")
res = meet(4, Fake(claude_propose=say("rule C", replaces=A), codex_check=YES, codex_propose=[say("x" * 401), say()]))
ok("better on trial too: kept, the next one is compared beside it", rules("claude") == [("rule A", "kept"), ("rule C", "compare")]
   and in_force("claude") == (["rule A"], "compare"), rules("claude"))
ok("the result is reported", "続ける" in text(res) and "試している間 5戦2勝" in text(res), text(res))
ok("too long is refused without asking", rules("codex") == [])
# ---- the next one: passed, then the real trades go badly
C = "MR-20270116-claude"
scenes(C, "compare", [2.0] * 10, W(4) + timedelta(days=1))
meet(5, Fake(claude_propose=say(), codex_propose=say()))
ok("now it replaces", rules("claude") == [("rule A", "replaced"), ("rule C", "trial")], rules("claude"))
trades("ai", W(5) + timedelta(days=1), [-1.0] * 9, "e")
res = meet(6, Fake(claude_propose=say(), codex_propose=say()))
ok("a bad trial ends early, the old rule returns", rules("claude") == [("rule A", "kept"), ("rule C", "reverted")], rules("claude"))
ok("told in the report", "元に戻した" in text(res), text(res))

# ---- failures
down = ai.TickError(502, "runner_unavailable")
f = Fake(claude_propose=[down, down], codex_propose=say("rule K"), claude_check=YES)
res = meet(7, f)
ok("one part fails, the other goes on", res["status"] == "failed" and rules("codex") == [("rule K", "compare")] and "会議できず" in text(res))
f = Fake(claude_propose=say())
res = meet(7, f)
ok("only the failed part again", res["status"] == "ok" and len(f.calls) == 1 and "rule K" in text(res), res)
ok("one retry", meet(8, Fake(claude_propose=[down, say()], codex_propose=say()))["status"] == "ok")
# ---- no better, or it hardly changes anything: dropped, never traded
K = "MR-20270206-codex"
scenes(K, "compare", [2.0, -1.0, -1.0] * 3 + [0.0], W(8) + timedelta(days=1))
res = meet(9, Fake(claude_propose=say(), codex_propose=say("rule L"), claude_check=YES))
ok("a tie is dropped, the next is compared", rules("codex") == [("rule K", "dropped"), ("rule L", "compare")] and "やめた" in text(res), rules("codex"))
scenes("MR-20270220-codex", "compare", [2.0] * 4, W(9) + timedelta(days=1))
meet(12, Fake(claude_propose=say(), codex_propose=say()))
ok("three weeks and too few scenes: dropped", rules("codex")[-1] == ("rule L", "dropped"), rules("codex"))
ok("nothing to report", "まだなし" in text(meet(13, Fake(claude_propose=say(), codex_propose=say()))))
for i in range(4):
    with closing(ai.connection(ACC)) as db, db:
        db.execute("INSERT INTO ai_meeting_rules(id,trader,text,adopted_at,status) VALUES(?,?,?,?,'kept')", (f"k{i}", "claude", f"k{i}", SAT.isoformat()))
meet(14, Fake(claude_propose=[say("six"), say("six", replaces="k0")], codex_check=YES, codex_propose=say()))
ok("five at most, a swap is fine", ("six", "compare") in rules("claude") and ("k0", "kept") in rules("claude"))
with closing(ai.connection(ACC)) as db:
    ok("the trader is told what it would replace", ai.rule_test(db, ai.TRADERS["claude"])["replacesText"] == "k0")
long = mt._split(["あ" * 700] * 6 + ["い" * 4500])
ok("long talks are split, nothing lost", all(len(m) <= 1900 for m in long) and sum(m.count("あ") + m.count("い") for m in long) == 8700)
with closing(ai.connection(ACC)) as db, db:
    db.execute("UPDATE ai_meeting_rules SET status='reverted'")
res = meet(15, Fake(claude_propose=[{**say("rule Z"), "say": "SAYP"}, {**say(), "say": "SAYN"}], codex_check={**NO, "say": "SAYC"}, codex_propose=say()))
ok("say is shown, then the withdrawal", all(w in text(res) for w in ("SAYP", "SAYC", "SAYN", "取り下げ", "反対 ❌")), text(res))


def fresh():
    with closing(ai.connection(ACC)) as db, db:
        db.execute("UPDATE ai_meeting_rules SET status='reverted'")


def fix(t_):
    return {**NO, "say": "SAYC", "amended": t_}


TAKE = {**say("ignored"), "accept": True, "say": "SAYT"}
fresh()
f = Fake(claude_propose=[say("rule P"), TAKE], codex_check=fix("rule P exact"), codex_propose=say())
res = meet(16, f)
ok("the other's wording is taken as it is, no second check", ("rule P exact", "compare") in rules("claude") and len(f.calls) == 4, f.calls)
ok("told step by step", all(w in text(res) for w in ("rule P", "こう直せば賛成", "rule P exact", "受け入れる ⭕", "SAYT")) and "取り下げ" not in text(res), text(res))
print(res["messages"][1])
fresh()
f = Fake(claude_propose=[say("rule Q"), say("rule Q2"), TAKE], codex_check=[fix("Q exact"), fix("Q2 exact")], codex_propose=say())
meet(17, f)
ok("own revision, then yes to the second wording", ("Q2 exact", "compare") in rules("claude") and f.calls[4][2]["lastAnswer"] is True and f.calls[2][2]["lastAnswer"] is False)
fresh()
res = meet(18, Fake(claude_propose=[say("rule R"), say("rule R2"), say("rule R3")], codex_check=[fix("R exact"), fix("R2 exact")], codex_propose=say()))
ok("after the second refusal only yes or no: a third proposal is dropped", not any(r[0][:2] in ("R ", "R2") or "rule R" in r[0] for r in rules("claude")) and "取り下げ" in text(res), rules("claude"))
fresh()
f = Fake(claude_propose=[say("rule S"), TAKE, TAKE], codex_check=[NO, fix("x" * 401)], codex_propose=say())
meet(19, f)
ok("nothing to accept without a wording, and none over the limit", not any(r[1] == "compare" for r in rules("claude")) and len(f.calls) == 5, (rules("claude"), f.calls))
print(count, "passed")
