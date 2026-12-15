"""Real AIs, copies only: both trader answers with a change under comparison, then (argument "meeting") a meeting.

Runs in a throwaway container with the runner; the databases are copied to /tmp and no order can be sent."""
import json, os, sqlite3, sys
sys.path.insert(0, "/app")
from datetime import timedelta
import workflow_ai_trade as ai
import workflow_compare as co
import workflow_meeting as mt
import workflow_whatif as wi
from market_data import latest_market_data
from workflow_memory import as_time

os.makedirs("/tmp/dry", exist_ok=True)
paths = []
for n in ("virtual-account.sqlite3", "forecast-memory.sqlite3"):
    a, b = sqlite3.connect(f"file:/runtime/data/{n}?mode=ro", uri=True), sqlite3.connect("/tmp/dry/" + n)
    a.backup(b); a.close()
    if n[0] == "v":
        b.execute("DELETE FROM ai_meetings"); b.commit()
    b.close(); paths.append("/tmp/dry/" + n)
ACC, EXP = paths
db = ai.connection(ACC)
TEXT = "すべての注文で、損切り幅を直近の確定H1足3本の平均値幅（高値−安値）以上にする。その幅で2R以上の利確が上位足の次のラインの手前に収まらないなら、注文しない。"
data = latest_market_data(for_analysis=True)
for name, mode in [a.split(":") for a in sys.argv[1:] if ":" in a]:
    charts = [ai._trim_chart(c) for c in data["charts"] if c["symbol"] in ai.SYMBOLS]
    row = db.execute("SELECT * FROM ai_calls WHERE trader=? AND status='ok' "
                     "ORDER BY called_at DESC LIMIT 1", (name,)).fetchone()
    own = db.execute("SELECT text FROM ai_meeting_rules WHERE trader=? AND status IN ('compare','trial')", (name,)).fetchone()
    rule = {"id": "DRY", "mode": mode, "text": own["text"] if own else TEXT, "replacesText": ""}
    context = {**json.loads(row["input"]), "practiceExamples": [], "ruleTest": rule,
               "meetingRules": [{"id": "DRY", "text": rule["text"], "status": "trial"}] if mode == "trial" else []}
    at = as_time(row["called_at"])
    for chart in charts:
        chart.update(freshness="ready", captured_at=at.isoformat(), last_tick_at=at.isoformat())
        for frame, minutes in (("D1", 1440), ("H4", 240), ("H1", 60), ("M15", 15), ("M5", 5)):
            chart["bars"][frame] = [{**b, "is_closed": as_time(b["open_time"]) + timedelta(minutes=minutes) <= at}
                                    for b in chart["bars"].get(frame, []) if as_time(b["open_time"]) <= at]
    context["account"].update(open=[], pending=[])
    context["measures"] = ai.measures(charts)
    print("measures", json.dumps(context["measures"], ensure_ascii=False)[:1500]); print("bytes", len(json.dumps(context["measures"])))
    reply = ai._runner({"callId": "dry-" + name, "trader": name, "context": context,
                        "marketContext": {"read_at": at.isoformat(), "charts": charts}})
    print(name, mode, json.dumps({k: reply.get(k) for k in ("summary", "orders", "skipPlans", "ruleTests", "memo", "usage")}, ensure_ascii=False, indent=1))
    quotes = (context.get("execution") or {}).get("quotes") or {}
    plans = wi.save_plans(reply.get("skipPlans"), name, "dry", at, context["readySymbols"], set(), quotes, context["prices"], set(), EXP)
    applied = {"orders": [{**o, "accepted": True} for o in reply["orders"]], "skipPlans": plans}
    print("saved", co.save(reply.get("ruleTests"), rule, name, "dry-" + name, at, applied, context["readySymbols"], set(), quotes, context["prices"], EXP))
    from fx_analyzer_mcp.bridge import load_config
    from market_data import ReadOnlyEventStore
    config = load_config(); store = ReadOnlyEventStore(config.database); targets = {t["symbol"]: t for t in config.targets}
    co.evaluate(lambda s: ai.recent_bars(store, targets[s], count=ai.WHATIF_BARS), ai._now(), EXP)
    print("stats", co.stats("DRY", mode, EXP), json.dumps(co.examples("DRY", mode, EXP), ensure_ascii=False))
db.close()
if "meeting" in sys.argv:
    res = mt.hold(ACC, EXP)
    print(res["status"], [len(m) for m in res["messages"]]); print("\n\n=====\n\n".join(res["messages"]))
