"""Saturday meeting of the two AI traders (user decision 2026-12-12: they improve between themselves, the user only
sees the results).

n8n calls POST /ai-trade/meeting on Saturday morning. Per trader:
1. the server judges the change under way (workflow_compare: old way against new way on the same scenes).
   "compare", no orders: better over COMPARE_SCENES scenes = it goes on trial, else dropped.
   "trial", on the demo account: better over the scenes of the trial too = kept, else taken back.
2. the trader reads both traders' records and proposes one change to its own way of trading, and may take over
   lessons of the other as candidates (no weight, its own trades must support them).
3. the other AI checks the proposal against the records. With a refusal it can hand over the wording it would approve:
   the trader takes it as it is (no second check), or revises its own once, or gives up.
4. an approved change is compared first (context.ruleTest); on trial and kept it is in context.meetingRules.
The numbers decide, not the AIs' impression. The meeting only writes these texts: risk per trade, the required stop,
the demo account and the program itself are enforced by the server elsewhere and cannot be changed here.
"""
import json
import sqlite3
import time
from contextlib import closing
from datetime import datetime, timedelta
from threading import Lock

import workflow_ai_trade as ai
import workflow_compare as compare
import workflow_experience as experience
import workflow_whatif as whatif
from workflow_memory import as_time

COMPARE_SCENES = 10                # counted scenes (the way changed, something filled, one per move)
COMPARE_LIMIT = timedelta(weeks=3)
SCENES_MIN = 5                     # fewer than this at a limit: the change hardly changes anything, dropped
TRIAL_TRADES = 20                  # the trial ends with this many trades, or COMPARE_SCENES scenes and TRIAL_MIN trades
TRIAL_MIN = 5
TRIAL_LIMIT = timedelta(weeks=6)
STOP_R, STOP_TRADES = -8.0, 8      # early end of a trial that goes badly
BASE_MIN = 10                      # fewer trades before the trial are no yardstick: then it must not lose
MAX_RULES = 5
MAX_TEXT = 400
MAX_BORROW = 2
RETRY_WAIT = 60
DISCORD_MAX = 1900
LOCK = Lock()


# ---- numbers ---------------------------------------------------------------------------------

def _closed(db, trader):
    """Closed trades, oldest first, with the time the order was placed (= which rules the trader had)."""
    return [{"placed": as_time(r["placed_at"]), "exit": as_time(r["exit_time"]), "r": r["r"] or 0.0} for r in db.execute(
        """SELECT t.r, t.exit_time, o.placed_at FROM trades t JOIN orders o ON o.id=t.id
           WHERE t.account=? AND t.status='closed' ORDER BY t.exit_time""", (trader.account,))]


def _stats(rows):
    total = sum(r["r"] for r in rows)
    return {"trades": len(rows), "wins": sum(r["r"] > 0 for r in rows), "r": round(total, 2),
            "mean_r": round(total / len(rows), 3) if rows else None}


def trial_numbers(db, trader, rule):
    start = as_time(rule["trial_at"] or rule["adopted_at"])
    rows = _closed(db, trader)
    return _stats([r for r in rows if r["placed"] < start][-TRIAL_TRADES:]), _stats([r for r in rows if r["placed"] >= start])


def judge(db, trader, now, exp_path=None):
    """Decide about the trader's change under way. Returns {"id", "text", "phase", "verdict", "pairs", "before", "during"}
    or None. verdict: "running" | "promoted" (compare -> trial) | "dropped" | "kept" | "reverted"."""
    rule = db.execute("SELECT * FROM ai_meeting_rules WHERE trader=? AND status IN ('compare','trial')", (trader.name,)).fetchone()
    if rule is None:
        return None
    phase, verdict = rule["status"], "running"
    pairs = compare.stats(rule["id"], phase, exp_path)
    better = pairs["scenes"] >= SCENES_MIN and pairs["r"] > 0
    result = {"id": rule["id"], "text": rule["text"], "phase": phase, "pairs": pairs, "before": None, "during": None}
    if phase == "compare":
        if pairs["scenes"] >= COMPARE_SCENES or now - as_time(rule["adopted_at"]) >= COMPARE_LIMIT:
            verdict = "promoted" if better else "dropped"
    else:
        before, during = trial_numbers(db, trader, rule)
        result.update(before=before, during=during)
        need = before["mean_r"] if before["trades"] >= BASE_MIN else 0.0
        enough = (pairs["scenes"] >= COMPARE_SCENES and during["trades"] >= TRIAL_MIN) or \
                 (pairs["scenes"] >= SCENES_MIN and during["trades"] >= TRIAL_TRADES)
        if during["trades"] >= STOP_TRADES and during["r"] <= STOP_R and during["mean_r"] < need:
            verdict = "reverted"  # whatever the replays say: the real trades go badly
        elif enough or now - as_time(rule["trial_at"] or rule["adopted_at"]) >= TRIAL_LIMIT:
            verdict = "kept" if better else "reverted"
    result["verdict"] = verdict
    if verdict == "running":
        return result
    with db:
        if verdict == "promoted":
            db.execute("UPDATE ai_meeting_rules SET status='trial', trial_at=?, result=? WHERE id=?",
                       (now.isoformat(), json.dumps(result, ensure_ascii=False), rule["id"]))
            if rule["replaces"]:
                db.execute("UPDATE ai_meeting_rules SET status='replaced' WHERE id=? AND status='kept'", (rule["replaces"],))
        else:
            db.execute("UPDATE ai_meeting_rules SET status=?, judged_at=?, result=? WHERE id=?",
                       (verdict, now.isoformat(), json.dumps(result, ensure_ascii=False), rule["id"]))
            if verdict == "reverted" and rule["replaces"]:
                db.execute("UPDATE ai_meeting_rules SET status='kept' WHERE id=? AND status='replaced'", (rule["replaces"],))
    return result


# ---- what the AIs read -------------------------------------------------------------------------

def _side(db, trader, week_start, exp_path):
    rows = _closed(db, trader)
    calls = db.execute("SELECT called_at, reply, applied FROM ai_calls WHERE trader=? AND status='ok' AND called_at>=? "
                       "ORDER BY called_at", (trader.name, week_start.isoformat())).fetchall()
    decisions = []
    for call in calls:
        reply = json.loads(call["reply"] or "{}")
        decisions.append({"at": call["called_at"], "orders": len(reply.get("orders") or []),
                          "summary": str(reply.get("summary", ""))[:220]})
    plans = [{"id": i["id"], "symbol": i["symbol"], "side": i["side"], "status": i["status"], "r": i["r"],
              "why_not": str(i.get("why_not") or "")[:160]}
             for i in whatif.rows_of(trader.name, exp_path, finished=True) if i["origin"] == "plan"][-40:]
    return {
        "name": trader.label,
        "total": _stats(rows), "week": _stats([r for r in rows if r["exit"] >= week_start]),
        "trades": experience.trade_evidence(limit=40, path=exp_path, owner=trader.name),
        "weekDecisions": decisions[-60:],
        "skippedPlans": plans, "whatIfTotals": whatif.totals(whatif.rows_of(trader.name, exp_path)),
        "experienceRules": experience.rules_for_review(path=exp_path, owner=trader.name),
        "meetingRules": ai.meeting_rules(db, trader),
        "reviewNotes": ai.load_state(db, trader).get("review_notes", ""),
    }


def _history(db, trader):
    rows = db.execute("SELECT * FROM ai_meeting_rules WHERE trader=? AND status IN ('dropped','reverted','replaced') "
                      "ORDER BY adopted_at DESC LIMIT 10", (trader.name,)).fetchall()
    return [{"text": r["text"], "status": r["status"], "result": json.loads(r["result"] or "null")} for r in rows]


# ---- the talk ----------------------------------------------------------------------------------

def _ask(trader, task, material, runner):
    for attempt in (1, 2):
        try:
            return runner({"trader": trader.name, "task": task, "material": material}, "/ai-meeting")
        except ai.TickError:
            if attempt == 2:
                raise
            time.sleep(RETRY_WAIT)


def _proposal(reply, allowed):
    text = " ".join(str(reply.get("change") or "").split())
    replaces = str(reply.get("replaces") or "")
    return {"change": text, "why": str(reply.get("why") or "")[:1200],
            "expected": str(reply.get("expected") or "")[:300],
            "say": str(reply.get("say") or "")[:800], "replaces": replaces if replaces in allowed else ""}


def _problem(proposal, rules):
    if len(proposal["change"]) > MAX_TEXT:
        return f"長すぎる（{MAX_TEXT}字まで）"
    if len(rules) >= MAX_RULES and not proposal["replaces"]:
        return f"決まりは{MAX_RULES}件まで。どれかと入れ替える（replaces）"
    return None


def _borrow(trader, other, ids, exp_path):
    theirs = {r["id"]: r for r in experience.rules_for_review(path=exp_path, owner=other.name)
              if r["source"] == "ai" and r["status"] != "retired"}
    taken = []
    for rule_id in [i for i in dict.fromkeys(ids or []) if i in theirs][:MAX_BORROW]:
        new = experience.add_candidate(theirs[rule_id]["statement"], theirs[rule_id]["scope"], [], exp_path, trader.name)
        if new:
            taken.append({"from": rule_id, "id": new, "statement": theirs[rule_id]["statement"]})
    return taken


def talk(db, trader, other, sides, trial, meeting_id, now, exp_path, runner):
    """One trader's part. Returns what was said and what came of it."""
    rules = ai.meeting_rules(db, trader)
    running = bool(trial and trial["verdict"] in ("running", "promoted"))
    material = {"you": sides[trader.name], "other": sides[other.name], "history": _history(db, trader),
                "trial": trial and {**trial, "scenes": compare.examples(trial["id"], trial["phase"], exp_path)},
                "trialRunning": running,
                "limits": {"maxRules": MAX_RULES, "maxCharacters": MAX_TEXT, "maxBorrow": MAX_BORROW}}
    allowed = {r["id"] for r in rules}
    said, adopted = [], None

    def adopt(proposal):
        rule_id = f"MR-{meeting_id}-{trader.name}"
        with db:
            db.execute("INSERT INTO ai_meeting_rules(id,trader,text,why,replaces,adopted_at,status) "
                       "VALUES(?,?,?,?,?,?,'compare')",
                       (rule_id, trader.name, proposal["change"], proposal["why"], proposal["replaces"], now.isoformat()))
        return rule_id

    reply = _ask(trader, "propose", material, runner)
    borrowed = _borrow(trader, other, reply.get("borrow"), exp_path)
    proposal = _proposal(reply, allowed)
    for turn in (1, 2):
        if running or not proposal["change"]:
            break
        problem = _problem(proposal, rules)
        if problem:
            check = {"verdict": "reject", "comment": problem, "by": "server"}
        else:
            answer = _ask(other, "check", {"proposer": sides[trader.name], "you": sides[other.name],
                                           "history": material["history"], "limits": material["limits"],
                                           "proposal": proposal}, runner)
            check = {"verdict": "approve" if answer.get("verdict") == "approve" else "reject",
                     "comment": str(answer.get("comment") or "")[:1200],
                     "say": str(answer.get("say") or "")[:800]}
            amended = " ".join(str(answer.get("amended") or "").split())
            # Only a text the server would take is offered.
            if check["verdict"] == "reject" and amended and not _problem({**proposal, "change": amended}, rules):
                check["amended"] = amended
        said.append({"proposal": proposal, "check": check})
        if check["verdict"] == "approve":
            adopted = adopt(proposal)
            break
        if turn == 2 and not check.get("amended"):
            break
        # Refused: take the other's wording as it is, revise it once, or give up. After the second refusal only
        # yes or no to the wording is left.
        reply = _ask(trader, "propose", {**material, "refused": said[-1], "lastAnswer": turn == 2}, runner)
        if reply.get("accept") is True and check.get("amended"):
            proposal = {**proposal, "change": check["amended"]}
            said[-1]["accepted"] = str(reply.get("say") or reply.get("why") or "")[:800]
            adopted = adopt(proposal)
            break
        proposal = _proposal(reply, allowed) if turn == 1 else {**proposal, "change": ""}
    # Only when the trader itself ended without a proposal; a refused one is told by the answers above.
    none = "" if proposal["change"] else str(reply.get("say") or reply.get("why") or "")[:800]
    return {"said": said, "adopted": adopted, "borrowed": borrowed, "why_none": none}


# ---- the report --------------------------------------------------------------------------------

def _r(value):
    return f"{value:+.1f}R"


def _score(stats):
    if not stats["trades"]:
        return "取引なし"
    return f"{stats['trades']}戦{stats['wins']}勝 {_r(stats['r'])}"


def _plain(value, size=600):
    """The AI's explanation for the user; line breaks would break the quote."""
    text = " ".join(str(value or "").split())
    return text if len(text) <= size else text[:size - 1] + "…"


def _pairs(pairs):
    if not pairs["scenes"]:
        return f"差が出た場面はまだなし（見比べた場面 {pairs['seen']}）"
    return (f"差が出た{pairs['scenes']}場面で、今までのやり方 {_r(pairs['old_r'])} → 新しいやり方 {_r(pairs['new_r'])}"
            f"（差 {_r(pairs['r'])}、良かった {pairs['better']}・悪かった {pairs['worse']}）")


def _progress(trial):
    if trial["phase"] == "compare" and trial["verdict"] == "running":
        return f"前の案を注文なしで比べている途中 {trial['pairs']['scenes']}/{COMPARE_SCENES}場面"
    if trial["verdict"] == "promoted":
        return "前の案をデモ取引で試し始める"
    return f"前の案をデモ取引で試している途中 {(trial['during'] or {}).get('trades', 0)}取引"


def _outcome(part):
    if part.get("error"):
        return "会議できず（AIを呼び出せなかった）"
    if part["adopted"]:
        return "新しいやり方を、まず注文なしで比べる"
    if part["trial"] and part["trial"]["verdict"] in ("running", "promoted"):
        return f"なし（{_progress(part['trial'])}）"
    if part["said"]:
        return "なし（案はまとまらず見送り）"
    return "なし（案を出さなかった）"


def _summary(result, day):
    parts = result["traders"].values()
    lines = [f"🤝 **{day:%m/%d} 週末のAI会議**", "", "**成績**"]
    lines += [f"{p['label']}：今週 {_score(p['week'])}／通算 {_score(p['total'])}" for p in parts]
    lines += ["", "**今週変えたこと**"] + [f"{p['label']}：{_outcome(p)}" for p in parts]
    lines += ["", "**前に変えたことの結果**"]
    before = []
    for part in parts:
        trial = part["trial"]
        if trial:
            word = {"kept": "続ける ⭕", "reverted": "元に戻した ❌", "dropped": "やめた ❌（取引では使わず）",
                    "promoted": "良かったので、次はデモ取引で試す ⭕", "running": "まだ判定前"}[trial["verdict"]]
            before += [f"{part['label']}：{word}", f"> {trial['text']}", _pairs(trial["pairs"])]
            if trial["during"]:
                before.append(f"デモ取引：試す前 {_score(trial['before'])} → 試している間 {_score(trial['during'])}")
    return lines + (before or ["まだなし"])


def _details(part, other):
    """The talk about one trader's way of trading, told as it went."""
    me = part["label"]
    lines = [f"💬 **{me}のやり方についての話し合い**"]
    if part.get("error"):
        return lines + ["", _outcome(part)]
    for turn, said in enumerate(part["said"], 1):
        proposal, check = said["proposal"], said["check"]
        lines += ["", f"**{me}の案{'' if len(part['said']) == 1 else turn}**", f"> {proposal['change']}",
                  f"理由：{_plain(proposal.get('say') or proposal['why'])}"]
        if proposal["expected"]:
            lines.append(f"ねらい：{_plain(proposal['expected'])}")
        who = "サーバー" if check.get("by") == "server" else other
        lines += ["", f"**{who}の返事：{'賛成 ⭕' if check['verdict'] == 'approve' else '反対 ❌'}**",
                  _plain(check.get("say") or check["comment"])]
        if check.get("amended"):
            lines += ["こう直せば賛成：", f"> {check['amended']}"]
        if "accepted" in said:
            lines += ["", f"**{me}の返事：この形を受け入れる ⭕**", _plain(said["accepted"])]
    if not part["adopted"] and part.get("why_none"):
        lines += ["", f"**{me}：{'案を取り下げ' if part['said'] else '今回は案なし'}**", _plain(part["why_none"])]
    if part.get("borrowed"):
        lines += ["", f"**{other}から学んだこと**（候補。自分の取引で確かめる）"]
        lines += [f"・{b['statement']}" for b in part["borrowed"]]
    result = (f"まず注文はせず、今までのやり方と同じ場面で比べる。差が出た場面が{COMPARE_SCENES}件たまって、"
              "良ければデモ取引で試す") if part["adopted"] else _outcome(part)
    return lines + ["", f"➡️ **結論**：{result}"]


def _split(lines):
    """Discord takes 2000 characters per message: cut between lines, a longer line inside."""
    chunks, now = [], ""
    for line in lines:
        for piece in [line[i:i + DISCORD_MAX] for i in range(0, len(line), DISCORD_MAX)] or [""]:
            if now and len(now) + 1 + len(piece) > DISCORD_MAX:
                chunks.append(now.strip("\n"))
                now = ""
            now = f"{now}\n{piece}" if now else piece
    return [c for c in chunks + [now.strip("\n")] if c]


def messages_of(result, day):
    """Discord messages in order: the results, then one talk per trader."""
    parts = list(result["traders"].values())
    messages = _split(_summary(result, day))
    for part, other in zip(parts, reversed(parts)):
        messages += _split(_details(part, other["label"]))
    return messages


def hold(path=None, exp_path=None, now=None, runner=None):
    """POST /ai-trade/meeting. Once per week; a part that failed is done again on the next call."""
    now, runner = now or ai._now(), runner or ai._runner
    local = now.astimezone(ai.JST)
    meeting_id = (local - timedelta(days=(local.weekday() + 2) % 7)).strftime("%Y%m%d")  # that week's Saturday
    monday = (local - timedelta(days=local.weekday())).replace(hour=0, minute=0, second=0, microsecond=0)
    if not LOCK.acquire(blocking=False):
        return {"id": meeting_id, "status": "busy", "messages": []}
    try:
        with closing(ai.connection(path)) as db:
            row = db.execute("SELECT * FROM ai_meetings WHERE id=?", (meeting_id,)).fetchone()
            if row and row["status"] == "ok":
                return {"id": meeting_id, "status": "already_done", "messages": []}
            done = json.loads(row["result"] or "{}").get("traders", {}) if row else {}
            db.execute("INSERT OR REPLACE INTO ai_meetings(id,started_at,status,result) VALUES(?,?,'running',?)",
                       (meeting_id, now.isoformat(), row["result"] if row else None))
            db.commit()
            traders = list(ai.TRADERS.values())
            # Both are judged before anyone speaks, so both read the same state.
            trials = {t.name: done[t.name]["trial"] if t.name in done else judge(db, t, now, exp_path) for t in traders}
            sides = {t.name: _side(db, t, monday, exp_path) for t in traders}
            result = {"traders": {}}
            for trader, other in zip(traders, reversed(traders)):
                part = done.get(trader.name)
                if not part or part.get("error"):
                    part = {"label": trader.label, "week": sides[trader.name]["week"],
                            "total": sides[trader.name]["total"], "trial": trials[trader.name]}
                    try:
                        part |= talk(db, trader, other, sides, trials[trader.name], meeting_id, now, exp_path, runner)
                    except (ai.TickError, AttributeError, TypeError, ValueError) as error:
                        part |= {"error": getattr(error, "error", type(error).__name__), "said": [], "adopted": None}
                result["traders"][trader.name] = part
            failed = any(p.get("error") for p in result["traders"].values())
            messages = messages_of(result, local)
            db.execute("UPDATE ai_meetings SET finished_at=?, status=?, result=? WHERE id=?",
                       (ai._now().isoformat(), "failed" if failed else "ok",
                        json.dumps({**result, "messages": messages}, ensure_ascii=False), meeting_id))
            db.commit()
            return {"id": meeting_id, "status": "failed" if failed else "ok", "messages": messages, **result}
    finally:
        LOCK.release()
