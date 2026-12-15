"""One real trader answer on an old call's context (runner only): nothing is applied, no order can be sent."""
import json, sqlite3, sys
sys.path.insert(0, "/app")
import workflow_ai_trade as ai
import workflow_whatif as wi
from datetime import timedelta
from market_data import latest_market_data
from workflow_memory import as_time
db = sqlite3.connect("file:/runtime/data/virtual-account.sqlite3?mode=ro", uri=True); db.row_factory = sqlite3.Row
data = latest_market_data(for_analysis=True)
for name in sys.argv[1:]:
    charts = [ai._trim_chart(c) for c in data["charts"] if c["symbol"] in ai.SYMBOLS]
    row = db.execute("SELECT * FROM ai_calls WHERE trader=? AND status='ok' ORDER BY called_at DESC LIMIT 1", (name,)).fetchone()
    context = {**json.loads(row["input"]), "practiceExamples": []}
    # Rewind the candles to the moment of that call, so the market looks open. Its orders are taken out of the account.
    at = as_time(row["called_at"])
    for chart in charts:
        chart.update(freshness="ready", captured_at=at.isoformat(), last_tick_at=at.isoformat())
        for frame, minutes in (("D1", 1440), ("H4", 240), ("H1", 60), ("M15", 15), ("M5", 5)):
            chart["bars"][frame] = [{**b, "is_closed": as_time(b["open_time"]) + timedelta(minutes=minutes) <= at}
                                    for b in chart["bars"].get(frame, []) if as_time(b["open_time"]) <= at]
    context["account"].update(open=[], pending=[])
    reply = ai._runner({"callId": "test-" + name, "trader": name, "context": context,
                        "marketContext": {"read_at": at.isoformat(), "charts": charts}})
    print(name, json.dumps({k: reply.get(k) for k in ("summary", "orders", "skipPlans", "usage")}, ensure_ascii=False, indent=1))
    quotes = (context.get("execution") or {}).get("quotes") or {}
    saved = wi.save_plans(reply.get("skipPlans"), name, "test", ai._now(), context["readySymbols"], set(), quotes,
                          context["prices"], set(), "/tmp/trade-exp.sqlite3")
    print("saved", json.dumps(saved, ensure_ascii=False))
