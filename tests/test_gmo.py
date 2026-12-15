"""workflow_gmo without the network: python test_gmo.py (inside the fx-analyzer image, PYTHONPATH with the module)."""
import tempfile
import time
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

import workflow_gmo as gmo
from fx_analyzer_mcp.analysis import context_health
from fx_analyzer_mcp.deltas import EventStore
from fx_analyzer_mcp.review_export import LIMITS

UTC = timezone.utc
TARGET = {"source_id": "gmo", "chart_id": "Chart-EURJPY", "symbol": "EURJPY#"}


def at(text):
    return datetime.fromisoformat(text).replace(tzinfo=UTC)


class Market:
    """A fake GMO: a price for every open minute, Monday 22:00 UTC (Sunday) to Friday 21:00 UTC."""

    def __init__(self):
        self.now, self.open, self.fail, self.frozen, self.calls = None, True, False, None, 0

    def bars(self, interval, when):
        self.calls += 1
        if self.fail:
            raise OSError("down")
        if interval == "1day":
            first, last, step = at(f"{when}-01-01T21:00"), at(f"{when}-12-31T21:00"), 86400
        else:
            day = datetime.strptime(when, "%Y%m%d").replace(tzinfo=UTC)
            first, last = day - timedelta(hours=3), day + timedelta(hours=21)
            step = 3600 if interval == "1hour" else 300
        rows, t, limit = [], int(first.timestamp()), self.frozen or self.now
        while t < last.timestamp() and t <= limit.timestamp():
            moment = datetime.fromtimestamp(t, UTC)
            hours = (moment.weekday() * 24 + moment.hour)
            closed = 4 * 24 + 21 <= hours < 6 * 24 + (21 if interval == "1day" else 22)
            if not closed:
                price = 170 + (t // 300 % 997) / 1000
                rows.append((t, price, price + .01, price - .01, price + .005))
            t += step
        return rows


class GmoTest(unittest.TestCase):
    def setUp(self):
        self.market = Market()
        self.saved = gmo.klines, gmo.ticker
        gmo.klines = lambda symbol, interval, when: self.market.bars(interval, when)
        gmo.ticker = lambda symbol: (self.market.open, self.market.now)
        folder = tempfile.TemporaryDirectory(ignore_cleanup_errors=True)
        self.addCleanup(folder.cleanup)
        self.path, self.store = Path(folder.name) / "gmo.sqlite3", EventStore(Path(folder.name) / "events.sqlite3")

    def tearDown(self):
        gmo.klines, gmo.ticker = self.saved

    def run_at(self, text):
        self.market.now = at(text)
        return gmo.update(TARGET, self.store, path=self.path, now=self.market.now)

    def context(self):
        return self.store.analysis_context("gmo", "Chart-EURJPY", "EURJPY#", LIMITS)

    def health(self, text):
        return context_health(self.context(), 300, at(text))

    def fill(self, text):
        self.market.now = at(text)
        gmo.backfill("EURJPY#", path=self.path, now=self.market.now, pause=0, log=lambda *a: None)

    def test_cuts_follow_the_server_clock(self):
        def show(frame, text):
            return [gmo.iso(t) for t in gmo.cut(frame, int(at(text).timestamp()))]
        self.assertEqual(show("D1", "2026-12-10T21:59"), ["2026-12-09T22:00:00Z", "2026-12-10T22:00:00Z"])
        self.assertEqual(show("D1", "2026-07-07T21:00"), ["2026-07-07T21:00:00Z", "2026-07-08T21:00:00Z"])
        self.assertEqual(show("H4", "2026-12-11T01:59"), ["2026-12-10T22:00:00Z", "2026-12-11T02:00:00Z"])
        self.assertEqual(show("W1", "2026-12-11T12:00"), ["2026-12-05T22:00:00Z", "2026-12-12T22:00:00Z"])

    def test_needs_the_history_first(self):
        self.assertEqual(self.run_at("2026-12-10T12:01"), "backfill_needed")
        self.assertEqual(self.context()["status"], "no_data")

    def test_open_market_is_ready_and_bars_are_right(self):
        self.fill("2026-12-10T11:58")
        self.assertEqual(self.run_at("2026-12-10T12:01"), "ok")
        self.assertEqual(self.run_at("2026-12-10T12:06"), "ok")
        self.assertEqual(self.health("2026-12-10T12:06:30"), "ready")
        bars = self.context()["bars"]
        self.assertEqual({f: len(b) for f, b in bars.items() if f != "W1"},
                         {f: n for f, n in LIMITS.items() if f != "W1"})
        self.assertGreater(len(bars["W1"]), 190)
        self.assertEqual([(b["open_time"], b["is_closed"]) for b in bars["M5"][:2]],
                         [("2026-12-10T12:05:00Z", False), ("2026-12-10T12:00:00Z", True)])
        self.assertTrue(all(b["sma75"] is not None for f in ("M5", "M15", "H1", "H4", "D1") for b in bars[f]))
        for frame in LIMITS:
            self.assertEqual(sum(not b["is_closed"] for b in bars[frame]), 1, frame)

    def test_deltas_equal_a_fresh_start(self):
        self.fill("2026-12-10T11:58")
        for text in ("2026-12-10T12:01", "2026-12-10T12:06", "2026-12-10T13:01", "2026-12-10T22:06", "2026-12-11T09:01"):
            self.run_at(text)
        step = self.context()["bars"]
        other = EventStore(self.store.path.with_name("fresh.sqlite3"))
        gmo.update(TARGET, other, path=self.path, now=self.market.now)
        self.assertEqual(step, other.analysis_context("gmo", "Chart-EURJPY", "EURJPY#", LIMITS)["bars"])

    def test_gap_of_several_days_is_filled(self):
        self.fill("2026-12-03T11:58")
        self.run_at("2026-12-03T12:01")
        self.run_at("2026-12-10T12:01")
        times = [b["open_time"] for b in self.context()["bars"]["M5"]]
        for text in ("2026-12-03T12:05:00Z", "2026-12-04T20:55:00Z", "2026-12-06T22:00:00Z", "2026-12-09T03:00:00Z"):
            self.assertIn(text, times)

    def test_closed_market_goes_stale_and_rests(self):
        self.fill("2026-12-11T20:40")
        self.run_at("2026-12-11T20:56")
        self.market.open = False
        self.run_at("2026-12-11T21:01")
        self.run_at("2026-12-11T21:16")
        self.assertEqual(self.health("2026-12-11T21:16:30"), "stale")
        calls, head = self.market.calls, self.context()["event_pk"]
        self.assertEqual(self.run_at("2026-12-12T09:01"), "market_closed")
        self.assertEqual((self.market.calls, self.context()["event_pk"]), (calls, head))
        self.market.open = True
        self.assertEqual(self.run_at("2026-12-13T22:06"), "ok")
        self.assertEqual(self.health("2026-12-13T22:06:30"), "ready")

    def test_prices_without_new_bars_are_not_fresh(self):
        self.fill("2026-12-10T11:58")
        self.run_at("2026-12-10T12:01")
        self.market.frozen = at("2026-12-10T12:01")
        self.run_at("2026-12-10T12:31")
        self.assertEqual(self.health("2026-12-10T12:31:30"), "stale")

    def test_failure_keeps_the_last_state(self):
        self.fill("2026-12-10T11:58")
        self.run_at("2026-12-10T12:01")
        head = self.context()["event_pk"]
        self.market.fail = True
        with self.assertRaises(OSError):
            self.run_at("2026-12-10T12:06")
        self.assertEqual(self.context()["event_pk"], head)
        with self.assertRaises(TimeoutError):
            gmo.update(TARGET, self.store, path=self.path, now=self.market.now, deadline=time.monotonic() - 1)


if __name__ == "__main__":
    unittest.main()
