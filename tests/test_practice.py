"""Practice trades from the Main-PC practice EA, on a throwaway database."""
import os
import sys

sys.path.insert(0, "/app")
import workflow_account as acc

DB = "/tmp/practice-test.sqlite3"
if os.path.exists(DB):
    os.remove(DB)
base = {"id": "P-USDJPY-1763600000-123", "symbol": "USDJPY#", "side": "buy", "timeframe": "H1",
        "entry_time": "2025-11-20T05:00:00Z", "entry_price": 156.20, "sl": 155.90, "final_sl": 156.00, "tp": 156.80,
        "exit_time": "2025-11-20T09:00:00Z", "exit_price": 156.80, "exit_reason": "tp", "rationale": "H1押し目 21SMA反発"}
print(acc.record_practice(base, DB))
assert acc.record_practice(base, DB)["recorded"] is False  # resend is harmless
manual = dict(base, id="P-USDJPY-1763600000-124", exit_price=156.05, exit_reason="manual", tp=None)
assert acc.record_practice(manual, DB)["r"] == -0.5
for bad, why in ((dict(base, id="x"), "invalid id"), (dict(base, id="P-bad-sl-0001", sl=156.5), "stop_on_wrong_side"),
                 (dict(base, id="P-bad-exit-001", exit_reason="magic"), "invalid exit_reason"),
                 (dict(base, id="P-bad-time-001", exit_time="2025-11-19T00:00:00Z"), "invalid times"),
                 (dict(base, id="P-no-sl-00001", sl=None), "invalid price")):
    try:
        acc.record_practice(bad, DB)
    except ValueError as error:
        assert str(error) == why, (str(error), why)
    else:
        raise AssertionError(why)
s = acc.summary(DB)["accounts"]["practice"]
print({k: s[k] for k in ("trades", "wins", "total_r", "max_drawdown_r")}, s["recent"][0]["rationale"])
assert s["trades"] == 2 and s["total_r"] == 1.5
assert acc.summary(DB)["accounts"]["user"]["trades"] == 0
# A recreated real trade goes to the user account.
real = acc.record_practice(dict(base, id="P-USDJPY-1763600000-200", rationale="実トレード再現 H4押し目"), DB)
assert real["account"] == "user" and real["recorded"], real
summ = acc.summary(DB)["accounts"]
assert summ["user"]["trades"] == 1 and summ["practice"]["trades"] == 2
print("ALL OK")
