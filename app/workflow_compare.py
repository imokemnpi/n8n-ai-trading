"""Old way against new way on the same scene (user decision 2026-12-12, from Codex's review of the learning loop).

A change approved in the Saturday meeting is first compared without any order, then traded on the demo account:
  - "compare": the trader goes on trading its usual way. Per symbol it also writes what it would do under the new rule.
  - "trial":   the trader follows the new rule. Per symbol it also writes what it would do without it.
A scene = one symbol in one call. Both answers are replayed on the same bars (workflow_whatif.replay) and the scene's
result is R(new) - R(old):
  - order against skip: the skip is 0R, so an avoided loss and a missed win both show up,
  - order against order: both replayed, also the one that was really placed (same rules for both),
  - skip against skip: the two orders it would have placed; this is how a trader that hardly trades still learns where
    to place them. An unfilled order is 0R.
Scenes of one symbol that overlap (at least SAME_MOVE) count once, the first. No R from here enters an account.
"""
import json
from contextlib import closing
from datetime import timedelta

import workflow_experience as experience
import workflow_whatif as whatif
from workflow_memory import as_time

MAX_TESTS = 6
DONE = ("closed", "expired")
FIELDS = ("side", "entry", "price", "sl", "tp")


def _plan(item, act):
    return {"act": act, **{k: item.get(k) for k in FIELDS}}


def _has(plan):
    return plan.get("price") is not None


def _changed(old, new):
    if old["act"] == new["act"] == "skip" and not (_has(old) and _has(new)):
        return False  # neither trades and there is nothing to compare
    return old["act"] != new["act"] or any(old.get(k) != new.get(k) for k in FIELDS)


def save(tests, rule, owner, call_id, now, applied, ready, busy, quotes, prices, path=None):
    """Store the scenes of one call. applied: what the server accepted of the same reply (the way it really went).
    busy: symbols with a position or an order that is not from this call. Returns what happened to each."""
    actual = {o["symbol"]: _plan(o, "order") for o in applied.get("orders") or [] if o.get("accepted")}
    refused = {o.get("symbol") for o in applied.get("orders") or [] if not o.get("accepted")} - set(actual)
    for item in applied.get("skipPlans") or []:
        if item.get("accepted"):
            actual.setdefault(item["symbol"], _plan(item, "skip"))
    out, seen = [], set()
    with experience.LOCK, closing(experience.connection(path)) as db, db:
        for item in [t for t in (tests or []) if isinstance(t, dict)][:MAX_TESTS]:
            symbol, result = item.get("symbol"), {"symbol": item.get("symbol"), "accepted": False}
            out.append(result)
            if symbol in seen or symbol not in ready or symbol in refused or (symbol in busy and symbol not in actual):
                result["reason"] = "no_scene"
                continue
            base = actual.get(symbol) or {"act": "skip"}
            if item.get("same") is True:
                other = base
            else:
                act = "order" if item.get("act") == "order" else "skip"
                values = {k: whatif._price(item.get(k)) for k in ("price", "sl", "tp")}
                quote = (quotes or {}).get(symbol) or {}
                current = (quote.get("ask") if item.get("side") == "buy" else quote.get("bid")) \
                    or ((prices or {}).get(symbol) or {}).get("price")
                reason = whatif.check(item.get("side"), item.get("entry"), values["price"], values["sl"], values["tp"], current)
                if reason and act == "order":
                    result["reason"] = reason
                    continue
                other = {"act": "skip"} if reason else _plan({**item, **values}, act)
            seen.add(symbol)
            old, new = (base, other) if rule["mode"] == "compare" else (other, base)
            changed = _changed(old, new)
            db.execute("""INSERT OR IGNORE INTO rule_scenes(id,rule_id,owner,phase,call_id,symbol,placed_at,spread,changed,
                            old,new,why,status,updated) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                       (f"RS:{call_id}-{symbol}", rule["id"], owner, rule["mode"], call_id, symbol, now.isoformat(),
                        ((quotes or {}).get(symbol) or {}).get("spread") or 0.0, int(changed), json.dumps(old),
                        json.dumps(new), str(item.get("why") or "")[:400], "pending" if changed else "same", now.isoformat()))
            result.update(accepted=True, changed=changed)
    return out


def _followed(old, new):
    """The sides that need the bars: a skip against an order is 0R and is not replayed."""
    both = old["act"] == new["act"]
    return [p for p in (old, new) if p["act"] == "order" or (both and _has(p))]


def _value(plan, other):
    if not _has(plan) or (plan["act"] == "skip" and other["act"] == "order"):
        return 0.0
    return plan["done"]["r"] or 0.0


def evaluate(load_bars, now, path=None, load_m1=None):
    """Move every unfinished scene on the bars. Returns how many finished."""
    with closing(experience.connection(path)) as db:
        rows = db.execute("SELECT * FROM rule_scenes WHERE status='pending'").fetchall()
    if not rows:
        return 0
    bars = {s: load_bars(s) for s in {r["symbol"] for r in rows}}
    m1 = {s: load_m1(s) if load_m1 else [] for s in bars}
    finished = 0
    with experience.LOCK, closing(experience.connection(path)) as db, db:
        for row in rows:
            placed, old, new = as_time(row["placed_at"]), json.loads(row["old"]), json.loads(row["new"])
            legs = _followed(old, new)
            for leg in legs:
                before = leg.get("done") or {}
                if before.get("status") in DONE:
                    continue
                done = whatif.replay(leg["side"], leg["entry"], leg["price"], leg["sl"], leg["tp"], placed, bars[row["symbol"]],
                                     now, row["spread"], whatif.ORDER_HOURS, m1[row["symbol"]],
                                     as_time(before.get("filled_at")) if before.get("status") == "open" else None)
                leg["done"] = {**done, **{k: done[k] and done[k].isoformat() for k in ("filled_at", "exit_at")}}
            states = [leg["done"]["status"] for leg in legs]
            status, diff, end = "pending", None, None
            if "no_data" in states or (now - placed > whatif.GIVE_UP and any(s not in DONE for s in states)):
                status = "no_data"
            elif all(s in DONE for s in states):
                status = "closed"
                diff = round(_value(new, old) - _value(old, new), 3)
                ends = [as_time(leg["done"]["exit_at"]) for leg in legs if leg["done"]["exit_at"]]
                end = max([placed + experience.SAME_MOVE, *ends]).isoformat() if ends else None  # None: nothing filled
            db.execute("UPDATE rule_scenes SET old=?,new=?,status=?,diff=?,end_at=?,updated=? WHERE id=?",
                       (json.dumps(old), json.dumps(new), status, diff, end, now.isoformat(), row["id"]))
            finished += status != "pending"
    return finished


def _counted(rows):
    """The scenes that count: finished, something filled, and not on a move of that symbol already counted."""
    until, out = {}, []
    for row in rows:
        if row["status"] != "closed" or row["end_at"] is None:
            continue
        placed, end = as_time(row["placed_at"]), as_time(row["end_at"])
        if row["symbol"] in until and placed < until[row["symbol"]]:
            continue
        until[row["symbol"]] = end
        out.append(row)
    return out


def _rows(rule_id, phase, path):
    with closing(experience.connection(path)) as db:
        return db.execute("SELECT * FROM rule_scenes WHERE rule_id=? AND phase=? ORDER BY placed_at, id",
                          (rule_id, phase)).fetchall()


def stats(rule_id, phase, path=None):
    """{"seen", "changed", "waiting", "scenes", "better", "worse", "old_r", "new_r", "r"}; r = new - old over the
    counted scenes."""
    rows = _rows(rule_id, phase, path)
    counted, old_r, new_r = _counted(rows), 0.0, 0.0
    for row in counted:
        old, new = json.loads(row["old"]), json.loads(row["new"])
        old_r, new_r = old_r + _value(old, new), new_r + _value(new, old)
    return {"seen": len(rows), "changed": sum(r["changed"] for r in rows), "waiting": sum(r["status"] == "pending" for r in rows),
            "scenes": len(counted), "better": sum(r["diff"] > 0 for r in counted), "worse": sum(r["diff"] < 0 for r in counted),
            "old_r": round(old_r, 2), "new_r": round(new_r, 2), "r": round(new_r - old_r, 2)}


def examples(rule_id, phase, path=None, limit=20):
    """The newest counted scenes, for the meeting."""
    def short(plan):
        return {k: plan.get(k) for k in ("act", *FIELDS)} | {"r": (plan.get("done") or {}).get("r")}
    return [{"at": r["placed_at"], "symbol": r["symbol"], "old": short(json.loads(r["old"])), "new": short(json.loads(r["new"])),
             "difference_r": r["diff"], "why": r["why"]} for r in _counted(_rows(rule_id, phase, path))[-limit:]]
