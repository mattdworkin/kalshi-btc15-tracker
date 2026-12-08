import contextlib
import http.client
import io
import json
import logging
import os
import signal
import sqlite3
import sys
import tempfile
import unittest
import urllib.error
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).parent.parent))
import tracker

EARLY60 = tracker.STRATEGIES[0]  # flat: 13:00-12:30 remaining, >=60%


class EntrySignal(unittest.TestCase):
    def test_enters_leading_side_in_window(self):
        # 12:45 remaining, YES ask 0.65 -> enter YES
        self.assertEqual(
            tracker.entry_signal(EARLY60, 765, 0.65, 0.37), ("yes", 0.65))
        # NO clearly ahead
        self.assertEqual(
            tracker.entry_signal(EARLY60, 765, 0.33, 0.69), ("no", 0.69))

    def test_threshold_boundary(self):
        self.assertEqual(
            tracker.entry_signal(EARLY60, 780, 0.60, 0.42), ("yes", 0.60))
        self.assertIsNone(tracker.entry_signal(EARLY60, 780, 0.59, 0.43))

    def test_outside_window_no_entry(self):
        self.assertIsNone(tracker.entry_signal(EARLY60, 781, 0.90, 0.12))
        self.assertIsNone(tracker.entry_signal(EARLY60, 749, 0.90, 0.12))

    def test_missing_prices(self):
        self.assertIsNone(tracker.entry_signal(EARLY60, 765, None, None))


class MoneyMath(unittest.TestCase):
    def test_fee_matches_kalshi_table(self):
        # Official table: 100 contracts @ $0.50 -> $1.75 fee
        self.assertEqual(tracker.taker_fee(100, 0.50), 1.75)
        # 100 @ $0.60 -> $1.68
        self.assertEqual(tracker.taker_fee(100, 0.60), 1.68)
        # 1 @ $0.50 -> $0.02 (rounded up)
        self.assertEqual(tracker.taker_fee(1, 0.50), 0.02)

    def test_simulate_entry_unit_size(self):
        contracts, cost, fee = tracker.simulate_entry(0.65, 100.0)
        self.assertEqual(contracts, 153)
        self.assertAlmostEqual(cost, 99.45)
        self.assertGreater(fee, 0)

    def test_simulate_entry_exact_division(self):
        # 100 // 0.80 is 124 in floating point; $100 really buys 125.
        self.assertEqual(tracker.simulate_entry(0.80, 100.0)[0], 125)

    def test_settlement_win_and_loss(self):
        contracts, cost, fee = tracker.simulate_entry(0.65, 100.0)
        won, payout, pnl = tracker.settle_pnl("yes", contracts, cost, fee, "yes")
        self.assertTrue(won)
        self.assertEqual(payout, contracts)
        self.assertAlmostEqual(pnl, contracts - cost - fee)
        won, payout, pnl = tracker.settle_pnl("yes", contracts, cost, fee, "no")
        self.assertFalse(won)
        self.assertEqual(payout, 0.0)
        self.assertAlmostEqual(pnl, -cost - fee)


class RideSizing(unittest.TestCase):
    def test_starts_at_unit(self):
        self.assertEqual(tracker.next_ride_stake([]), (100.0, 0))

    def test_win_rolls_full_payout(self):
        # $100 entry won, payout ~$150 -> next stake $150, streak 1
        self.assertEqual(
            tracker.next_ride_stake([(True, 150.0, 0)]), (150.0, 1))

    def test_second_win_takes_profit_and_resets(self):
        history = [(True, 150.0, 0), (True, 300.0, 1)]
        self.assertEqual(tracker.next_ride_stake(history), (100.0, 0))

    def test_loss_resets(self):
        self.assertEqual(
            tracker.next_ride_stake([(True, 150.0, 0), (False, 0.0, 1)]),
            (100.0, 0))


class DbTestCase(unittest.TestCase):
    """In-memory DB with the API stubbed out; never touches data/ or network."""

    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)
        self.db.row_factory = sqlite3.Row
        self.db.executescript(tracker.SCHEMA)
        self.now = datetime.now(timezone.utc)
        self.markets = {}   # ticker -> market dict, or exception to raise
        self.fetched = []
        for p in (mock.patch.object(tracker, "fetch_market", self.fetch),
                  mock.patch.object(tracker, "api_get",
                                    side_effect=AssertionError("network")),
                  mock.patch("builtins.print")):
            p.start()
            self.addCleanup(p.stop)

    def fetch(self, ticker):
        self.fetched.append(ticker)
        market = self.markets[ticker]
        if isinstance(market, Exception):
            raise market
        return market

    def market(self, ticker, closes_in, strike="90000"):
        close = self.now + timedelta(seconds=closes_in)
        return {"ticker": ticker, "close_time": close.isoformat(),
                "open_time": (close - timedelta(minutes=15)).isoformat(),
                "floor_strike": strike,
                "yes_ask_dollars": "0.8000", "no_ask_dollars": "0.2200"}

    def interval(self, ticker, closes_in, **kw):
        tracker.record_interval(self.db, self.market(ticker, closes_in, **kw))

    def enter(self, ticker, seconds_ago=0, yes_ask=0.80):
        """Show the strategies an in-window snapshot."""
        tracker.maybe_enter(self.db, {
            "ticker": ticker, "seconds_remaining": 765,
            "ts": (self.now - timedelta(seconds=seconds_ago)).isoformat(),
            "yes_ask": yes_ask, "no_ask": 0.22})

    def trade(self, strategy, ticker):
        return self.db.execute(
            "SELECT * FROM trades WHERE strategy=? AND ticker=?",
            (strategy, ticker)).fetchone()


class Entry(DbTestCase):
    def test_one_entry_per_interval_at_first_price(self):
        self.interval("A", 765)
        self.enter("A", yes_ask=0.80)
        self.enter("A", yes_ask=0.90)
        n = self.db.execute("SELECT COUNT(*) FROM trades").fetchone()[0]
        self.assertEqual(n, 2)  # one per strategy
        self.assertEqual(self.trade("flat", "A")["price"], 0.80)


class RideEntry(DbTestCase):
    def setUp(self):
        super().setUp()
        self.interval("A", -135)
        self.interval("B", 765)
        self.enter("A", seconds_ago=900)  # 125 contracts of YES @ 0.80

    def test_waits_for_previous_result_then_rolls_payout(self):
        self.enter("B")
        self.assertIsNotNone(self.trade("flat", "B"))  # flat never waits
        self.assertIsNone(self.trade("ride", "B"))
        self.markets["A"] = {"result": "yes"}
        tracker.settle_finished(self.db)
        self.enter("B")
        t = self.trade("ride", "B")
        self.assertEqual((t["stake"], t["ride_streak"]), (125.0, 1))

    def test_loss_resets(self):
        self.markets["A"] = {"result": "no"}
        tracker.settle_finished(self.db)
        self.enter("B")
        t = self.trade("ride", "B")
        self.assertEqual((t["stake"], t["ride_streak"]), (100.0, 0))

    def test_interval_without_entry_keeps_the_ride(self):
        self.markets["A"] = {"result": "yes"}
        tracker.settle_finished(self.db)
        self.enter("B", yes_ask=0.55)  # no signal
        self.interval("C", 1665)
        self.enter("C", seconds_ago=-900)
        self.assertEqual(self.trade("ride", "C")["stake"], 125.0)

    def test_out_of_order_settlement_uses_newest_trade(self):
        self.markets["A"] = {"result": ""}
        # A goes stale, so C (entered long after) starts over at the unit.
        self.interval("C", 2 * 3600)
        self.enter("C", seconds_ago=-2 * 3600)
        self.assertEqual(self.trade("ride", "C")["stake"], 100.0)
        # C loses; A's win arriving afterwards must not be rolled.
        self.db.execute("UPDATE trades SET settled=1, won=0, payout=0"
                        " WHERE ticker='C'")
        self.markets["A"] = {"result": "yes"}
        tracker.settle_finished(self.db)
        self.assertEqual(self.trade("ride", "A")["won"], 1)
        later = self.now + timedelta(hours=3)
        self.assertEqual(tracker.ride_stake(self.db, "ride", later),
                         (100.0, 0))


class Settlement(DbTestCase):
    def settled(self):
        return {r["ticker"] for r in self.db.execute(
            "SELECT ticker FROM intervals WHERE settled=1")}

    def test_missed_while_offline(self):
        self.interval("OLD", -86400, strike=None)
        self.enter("OLD", seconds_ago=87000)
        self.markets["OLD"] = {"result": "yes", "floor_strike": 90000,
                               "expiration_value": "90100.5"}
        tracker.settle_finished(self.db, tracker.STALE_SECONDS)
        self.assertEqual(self.fetched, [])  # frequent pass skips old ones
        tracker.settle_finished(self.db)
        t = self.trade("flat", "OLD")
        self.assertEqual((t["won"], t["payout"]), (1, 125.0))
        self.assertAlmostEqual(t["pnl"], 125 - t["cost"] - t["fee"])
        row = self.db.execute("SELECT * FROM intervals").fetchone()
        self.assertEqual((row["floor_strike"], row["expiration_value"]),
                         (90000, 90100.5))
        tracker.settle_finished(self.db)
        self.assertEqual(self.fetched, ["OLD"])  # settled only once

    def test_skips_open_and_leaves_unresolved(self):
        self.interval("LIVE", 600)
        self.interval("CLOSED", -10)
        self.markets["CLOSED"] = {"result": ""}
        tracker.settle_finished(self.db)
        self.assertEqual(self.fetched, ["CLOSED"])
        self.assertEqual(self.settled(), set())

    def http_error(self, code):
        err = urllib.error.HTTPError("http://x", code, "err", {},
                                     io.BytesIO())
        self.addCleanup(err.close)
        return err

    def test_429_stops_the_pass(self):
        self.interval("OLD", -1000)
        self.interval("NEW", -100)
        self.markets["NEW"] = self.http_error(429)
        tracker.settle_finished(self.db)
        self.assertEqual(self.fetched, ["NEW"])

    def test_404_does_not_block_others(self):
        self.interval("OLD", -1000)
        self.interval("NEW", -100)
        self.markets["NEW"] = self.http_error(404)
        self.markets["OLD"] = {"result": "no"}
        tracker.settle_finished(self.db)
        self.assertEqual(self.settled(), {"OLD"})


class StopLoop(BaseException):
    """Breaks out of run(), which survives ordinary Exceptions."""


class RunLoop(DbTestCase):
    def run_loop(self, polls, n_sleeps):
        sleeps = []

        def sleep(seconds):
            sleeps.append(seconds)
            if len(sleeps) == n_sleeps:
                raise StopLoop

        with mock.patch.object(tracker, "fetch_open_market",
                               side_effect=polls), \
                mock.patch.object(tracker, "retry_delay",
                                  lambda failures, e, now: 10 * failures), \
                mock.patch.object(tracker.time, "sleep", sleep), \
                self.assertRaises(StopLoop):
            tracker.run(self.db)
        return sleeps

    def test_backs_off_on_errors_and_resets(self):
        live = self.market("LIVE", 300)
        boom = OSError("down")
        self.assertEqual(self.run_loop([boom, boom, live, boom], 4),
                         [10, 20, tracker.POLL_SECONDS, 10])

    def test_survives_database_error(self):
        live = self.market("LIVE", 300)
        locked = sqlite3.OperationalError("database is locked")
        with mock.patch.object(tracker, "record_snapshot",
                               side_effect=locked):
            self.assertEqual(self.run_loop([live, live], 2), [10, 20])

    def test_rechecks_result_between_rollovers(self):
        # Not resolved on the first check; picked up mid-interval.
        self.interval("A", -60)
        results = [{"result": ""}, {"result": "yes"}]
        with mock.patch.object(tracker, "fetch_market",
                               side_effect=results), \
                mock.patch.object(tracker, "SETTLE_SECONDS", 0):
            self.run_loop([self.market("LIVE", 300)] * 2, 2)
        row = self.db.execute(
            "SELECT settled FROM intervals WHERE ticker='A'").fetchone()
        self.assertEqual(row["settled"], 1)

    def test_settles_while_no_market_is_open(self):
        self.interval("A", -60)
        self.markets["A"] = {"result": "no"}
        self.assertEqual(self.run_loop([None], 1), [15.0])
        row = self.db.execute("SELECT settled FROM intervals").fetchone()
        self.assertEqual(row["settled"], 1)

    def test_startup_settles_intervals_left_from_days_ago(self):
        self.interval("OLD", -3 * 86400)
        self.markets["OLD"] = {"result": "no"}
        with mock.patch.object(tracker, "entry_window_passed",
                               return_value=False):
            self.run_loop([None], 1)
        self.assertEqual(self.fetched, [])  # not at the cost of an entry
        with mock.patch.object(tracker, "entry_window_passed",
                               return_value=True):
            self.run_loop([None], 1)
        row = self.db.execute("SELECT settled FROM intervals").fetchone()
        self.assertEqual(row["settled"], 1)

    def test_failed_poll_sends_nothing_else_and_keeps_state(self):
        self.interval("A", -60)
        self.markets["A"] = {"result": "no"}
        live = self.market("LIVE", 300)
        errors = [http.client.RemoteDisconnected("closed"),
                  http.client.IncompleteRead(b""), TimeoutError()]
        sleeps = self.run_loop([live, *errors, live], 5)
        self.assertEqual(sleeps, [tracker.POLL_SECONDS, 10, 20, 30,
                                  tracker.POLL_SECONDS])
        self.assertEqual(self.fetched, ["A"])
        self.assertEqual([self.db.execute(
            f"SELECT COUNT(*) FROM {t}").fetchone()[0]
            for t in ("intervals", "snapshots")], [2, 2])

    def test_failed_first_poll_does_not_settle(self):
        self.interval("A", -60)
        self.run_loop([OSError("down")], 1)
        self.assertEqual(self.fetched, [])

    def test_polls_fast_in_window_until_both_have_entered(self):
        for ask, delay in [("0.5500", 2.0), ("0.8000", tracker.POLL_SECONDS)]:
            market = {**self.market("LIVE", 765), "yes_ask_dollars": ask}
            with mock.patch.object(tracker, "fetch_open_market",
                                   return_value=market):
                self.assertEqual(tracker.poll_once(self.db, None)[1], delay)

    def test_survives_malformed_json(self):
        bad = json.JSONDecodeError("Expecting value", "<html>", 0)
        self.assertEqual(self.run_loop([bad, self.market("LIVE", 300)], 2),
                         [10, tracker.POLL_SECONDS])

    def test_records_startup_and_heartbeat(self):
        self.run_loop([self.market("LIVE", 300)], 1)
        meta = tracker.get_meta(self.db)
        self.assertEqual(meta["version"], tracker.VERSION)
        for key in ("collector_started_ts", "last_poll_ts",
                    "last_snapshot_ts"):
            self.assertIn(key, meta)

    def test_failing_backfill_slows_down_but_recording_goes_on(self):
        clock = iter(range(0, 1_000_000, 70))  # every loop 70s later
        with mock.patch.object(tracker, "backfill_pass",
                               return_value=False) as backfill, \
                mock.patch.object(tracker, "entry_window_passed",
                                  return_value=True), \
                mock.patch.object(tracker.time, "monotonic",
                                  lambda: next(clock)):
            sleeps = self.run_loop([self.market("LIVE", 300)] * 8, 8)
        self.assertEqual(sleeps, [tracker.POLL_SECONDS] * 8)
        self.assertLess(backfill.call_count, 5)


class Retry(unittest.TestCase):
    QUARTER = datetime(2026, 12, 8, 12, 0, tzinfo=timezone.utc)

    def setUp(self):
        p = mock.patch.object(tracker, "hold_until", 0.0)
        p.start()
        self.addCleanup(p.stop)

    def error(self, code, **headers):
        err = urllib.error.HTTPError(
            "http://x", code, "err",
            {k.replace("_", "-"): v for k, v in headers.items()},
            io.BytesIO())
        self.addCleanup(err.close)
        return err

    def delay(self, failures, error=None, elapsed=600):
        return tracker.retry_delay(failures, error or OSError(),
                                   self.QUARTER + timedelta(seconds=elapsed))

    def test_exponential_and_capped(self):
        with mock.patch.object(tracker.random, "uniform", return_value=1):
            self.assertEqual([self.delay(n) for n in (1, 2, 3, 4, 5, 10**6)],
                             [5, 10, 20, 40, 60, 60])
            limited = self.error(429)
            limited.retry_after = None
            self.assertEqual([self.delay(n, limited) for n in (1, 2)],
                             [10, 20])

    def test_jitter(self):
        delays = {self.delay(3) for _ in range(50)}
        self.assertGreater(len(delays), 10)
        self.assertTrue(all(15 <= d <= 25 for d in delays))

    def test_does_not_sleep_through_the_entry_window(self):
        for elapsed in (60, 90, 119):  # the window is 120-150s in
            for _ in range(50):
                wake = elapsed + self.delay(8, elapsed=elapsed)
                self.assertLessEqual(wake, 122)
        for elapsed in (120, 135, 150):
            for _ in range(50):
                d = self.delay(8, elapsed=elapsed)
                self.assertTrue(3 <= d <= 5, d)
        self.assertGreater(self.delay(8, elapsed=151), 40)

    def test_retry_after_is_honored_even_in_the_window(self):
        e = self.error(429)
        e.retry_after = 40.0
        self.assertGreaterEqual(self.delay(1, e, elapsed=130), 40)

    def test_parse_retry_after(self):
        self.assertEqual([tracker.parse_retry_after(v) for v in
                          ("7", " 0 ", "999999", None, "", "soon")],
                         [7, 0, tracker.RETRY_AFTER_MAX, None, None, None])
        later = datetime.now(timezone.utc) + timedelta(seconds=60)
        got = tracker.parse_retry_after(
            later.strftime("%a, %d %b %Y %H:%M:%S GMT"))
        self.assertTrue(55 < got <= 60, got)
        self.assertEqual(tracker.parse_retry_after(
            "Tue, 01 Dec 2020 00:00:00 GMT"), 0)

    def test_nothing_is_sent_until_retry_after_runs_out(self):
        with mock.patch.object(tracker.urllib.request, "urlopen",
                               side_effect=self.error(429, Retry_After="30")
                               ) as urlopen, \
                mock.patch.object(tracker.time, "monotonic") as clock:
            clock.return_value = 1000.0
            with self.assertRaises(urllib.error.HTTPError) as caught:
                tracker.api_get("/x")
            self.assertEqual(caught.exception.retry_after, 30)
            clock.return_value = 1029.0
            with self.assertRaises(tracker.RateLimited) as caught:
                tracker.api_get("/y")  # another endpoint: same limit
            self.assertEqual(caught.exception.retry_after, 1)
            self.assertEqual(urlopen.call_count, 1)
            clock.return_value = 1030.0
            with self.assertRaises(urllib.error.HTTPError):
                tracker.api_get("/x")
            self.assertEqual(urlopen.call_count, 2)


class Heartbeat(DbTestCase):
    def test_throttled(self):
        def beat(seconds, snapshot=True):
            tracker.heartbeat(self.db, self.now + timedelta(seconds=seconds),
                              snapshot)
            return tracker.get_meta(self.db)["last_poll_ts"]

        first = beat(0)
        self.assertEqual(beat(10), first)
        later = beat(31)
        self.assertNotEqual(later, first)

    def test_poll_without_a_market_is_not_a_snapshot(self):
        with mock.patch.object(tracker, "fetch_open_market",
                               return_value=None):
            tracker.poll_once(self.db, None)
        meta = tracker.get_meta(self.db)
        self.assertIn("last_poll_ts", meta)
        self.assertNotIn("last_snapshot_ts", meta)


# A quarter hour to anchor tests that need aligned intervals.
Q = tracker.epoch("2026-12-08T12:00:00Z")


class QuarterHourTestCase(DbTestCase):
    """Intervals by number: interval k closes k quarter hours after Q."""

    def kmarket(self, k, **kw):
        return {"ticker": f"KXBTC15M-{k}", "close_time": self.close(k),
                "open_time": self.close(k - 1), "floor_strike": 90000, **kw}

    def close(self, k):
        return tracker.iso(Q + 900 * k)

    def at(self, k, seconds=0):
        return datetime.fromtimestamp(Q + 900 * k + seconds, timezone.utc)

    def see(self, k):
        """The collector's first sight of interval k."""
        market = self.kmarket(k)
        missed = tracker.detect_gap(self.db, market, self.at(k - 1, 5))
        tracker.record_interval(self.db, market)
        return missed

    def settled_market(self, k, result="yes"):
        return self.kmarket(k, result=result, expiration_value="90100.5")

    def gap(self):
        return self.db.execute("SELECT * FROM gaps").fetchone()

    def count(self, table):
        return self.db.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]


class GapDetection(QuarterHourTestCase):
    def test_no_gap_on_first_run_or_consecutive_intervals(self):
        self.assertEqual([self.see(k) for k in (0, 1, 2)], [0, 0, 0])
        self.assertIsNone(self.gap())

    def test_records_missed_intervals(self):
        self.see(0)
        self.assertEqual(self.see(4), 3)
        g = self.gap()
        self.assertEqual((g["gap_start"], g["gap_end"]),
                         (self.close(0), self.close(3)))
        self.assertEqual((g["intervals_missed"], g["backfilled"]), (3, 0))

    def test_seeing_the_same_interval_again_adds_nothing(self):
        self.see(0)
        self.see(4)
        self.assertEqual(self.see(4), 0)
        self.assertEqual(self.count("gaps"), 1)

    def test_gap_is_not_stored_without_its_interval(self):
        # Otherwise a crash between the two would count the gap twice.
        self.see(0)
        tracker.detect_gap(self.db, self.kmarket(4), self.at(3))
        self.db.rollback()
        self.assertIsNone(self.gap())

    def test_poll_detects_gap_at_startup(self):
        self.see(0)
        with mock.patch.object(tracker, "fetch_open_market",
                               return_value=self.kmarket(3)):
            tracker.poll_once(self.db, None)
        self.assertEqual(self.gap()["intervals_missed"], 2)


class Backfill(QuarterHourTestCase):
    def setUp(self):
        super().setUp()
        self.see(0)
        self.see(4)  # missed 1, 2, 3

    def backfill(self, *pages, now=None):
        """One pass per page; returns the API paths requested."""
        with mock.patch.object(tracker, "api_get",
                               side_effect=list(pages)) as api:
            self.ok = tracker.backfill_pass(self.db, now or self.at(3, 600))
        return [c.args[0] for c in api.call_args_list]

    def http_error(self, code):
        err = urllib.error.HTTPError("http://x", code, "err", {},
                                     io.BytesIO())
        self.addCleanup(err.close)
        return err

    def test_fills_results_only(self):
        paths = self.backfill({"markets": [
            self.settled_market(k) for k in (3, 2, 1)], "cursor": ""})
        self.assertIn(f"min_close_ts={Q}", paths[0])
        self.assertIn(f"max_close_ts={Q + 2701}", paths[0])
        self.assertIn("series_ticker=KXBTC15M", paths[0])
        row = self.db.execute("SELECT * FROM intervals WHERE"
                              " ticker='KXBTC15M-2'").fetchone()
        self.assertEqual((row["source"], row["settled"], row["result"],
                          row["expiration_value"], row["floor_strike"]),
                         ("backfill", 1, "yes", 90100.5, 90000))
        self.assertEqual((self.gap()["backfilled"], self.gap()["done"]),
                         (3, 1))
        self.assertEqual((self.count("trades"), self.count("snapshots")),
                         (0, 0))
        self.assertEqual(self.backfill(now=self.at(50)), [])  # finished

    def test_ignores_unwanted_and_unresolved_markets(self):
        other = dict(self.settled_market(2), ticker="OTHER-2")
        self.backfill({"markets": [
            self.settled_market(0, "no"), self.settled_market(9),
            self.settled_market(3, ""), other, {}]})
        self.assertEqual(self.count("intervals"), 2)
        self.assertEqual((self.gap()["backfilled"], self.gap()["done"]),
                         (0, 0))

    def test_follows_cursor_across_passes(self):
        self.backfill({"markets": [self.settled_market(3)], "cursor": "c&1"})
        self.assertEqual(self.gap()["backfilled"], 1)
        paths = self.backfill({"markets": [
            self.settled_market(2), self.settled_market(1)]})
        self.assertIn("cursor=c%261", paths[0])
        self.assertEqual(self.gap()["done"], 1)

    def test_endless_cursor_is_capped(self):
        page = {"markets": [self.settled_market(99)], "cursor": "more"}
        n = 0
        while self.backfill(page) and n < 20:
            n += 1
        self.assertEqual(n, 3)

    def test_429_leaves_gap_for_later(self):
        paths = self.backfill(self.http_error(429))
        self.assertEqual((len(paths), self.ok), (1, False))
        self.backfill({"markets": [
            self.settled_market(k) for k in (1, 2, 3)]})
        self.assertEqual((self.ok, self.gap()["done"]), (True, 1))

    def test_malformed_response_is_survived(self):
        for page in ([], {"markets": [None]}, {"markets": "x"},
                     ValueError("bad json")):
            self.backfill(page)
            self.assertFalse(self.ok)

    def test_400_retries_without_status_filter(self):
        paths = self.backfill(self.http_error(400), {"markets": [
            self.settled_market(k) for k in (1, 2, 3)]})
        self.assertIn("status=settled", paths[0])
        self.assertNotIn("status=", paths[1])
        self.assertEqual(self.gap()["done"], 1)

    def test_waits_for_late_results_then_gives_up(self):
        empty = {"markets": [], "cursor": ""}
        self.backfill(empty)
        self.assertEqual(self.backfill(), [])  # not due again yet
        # Soon after the gap it looks again soon; later, less often.
        self.assertEqual(len(self.backfill(empty, now=self.at(3, 721))), 1)
        self.backfill(empty, now=self.at(5, 1))
        self.assertEqual(self.backfill(now=self.at(5, 600)), [])
        self.assertEqual(self.gap()["done"], 0)
        self.backfill(empty, now=self.at(3, 86401))
        self.assertEqual((self.gap()["done"], self.gap()["backfilled"]),
                         (1, 0))

    def test_stays_out_of_the_entry_window(self):
        for seconds, ok in [(0, False), (120, False), (150, False),
                            (160, True), (890, True)]:
            self.assertEqual(
                tracker.entry_window_passed(self.at(0, seconds)), ok)


class FileDbTestCase(unittest.TestCase):
    """A database file in a temporary directory."""

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name) / "data" / "t.db"
        handlers, level = list(tracker.log.handlers), tracker.log.level
        propagate = tracker.log.propagate

        def restore():
            for h in tracker.log.handlers:
                h.close()
            tracker.log.handlers[:] = handlers
            tracker.log.setLevel(level)
            tracker.log.propagate = propagate

        self.addCleanup(restore)

    def open(self):
        db = tracker.connect(self.path)
        self.addCleanup(db.close)
        return db


class Connect(FileDbTestCase):
    def test_pragmas(self):
        db = self.open()
        pragma = {p: db.execute(f"PRAGMA {p}").fetchone()[0] for p in
                  ("journal_mode", "busy_timeout", "synchronous")}
        self.assertEqual(pragma, {"journal_mode": "wal", "synchronous": 2,
                                  "busy_timeout": tracker.BUSY_TIMEOUT_MS})

    def test_upgrades_old_database_in_place(self):
        self.path.parent.mkdir()
        old = sqlite3.connect(self.path)
        old.executescript(
            "CREATE TABLE intervals (ticker TEXT PRIMARY KEY, open_time TEXT,"
            " close_time TEXT, floor_strike REAL, expiration_value REAL,"
            " result TEXT, settled INTEGER DEFAULT 0);"
            "INSERT INTO intervals (ticker, close_time)"
            " VALUES ('A', '2026-12-08T12:00:00Z');")
        old.close()
        self.open().close()
        db = self.open()  # and again: idempotent
        row = db.execute("SELECT * FROM intervals").fetchone()
        self.assertEqual((row["ticker"], row["source"]), ("A", "live"))
        db.execute("SELECT * FROM gaps")
        db.execute("SELECT * FROM meta")


class RunWithFile(FileDbTestCase):
    def run_until(self, poll):
        """run() with poll_once replaced by poll(db, stop)."""
        stop = tracker.StopFlag()
        with mock.patch.object(tracker, "poll_once",
                               lambda db, cur: poll(db, stop)), \
                mock.patch.object(tracker.time, "sleep"), \
                mock.patch.object(tracker, "pause"):
            tracker.run(None, self.path, stop)

    def test_reconnects_after_database_error(self):
        seen = []

        def poll(db, stop):
            seen.append(db)
            if len(seen) == 1:
                db.close()  # wedge it
                raise sqlite3.OperationalError("disk I/O error")
            db.execute("INSERT INTO meta VALUES ('k', 'v')")
            db.commit()
            stop(signal.SIGTERM, None)
            return None, 0

        self.run_until(poll)
        self.assertEqual(len(seen), 2)
        self.assertIsNot(seen[0], seen[1])
        self.assertEqual(tracker.get_meta(self.open())["k"], "v")

    def test_retries_when_database_cannot_be_opened(self):
        real, calls = tracker.connect, []

        def flaky(path):
            calls.append(path)
            if len(calls) < 3:
                raise sqlite3.OperationalError("unable to open database file")
            return real(path)

        def poll(db, stop):
            stop(signal.SIGTERM, None)
            return None, 0

        with mock.patch.object(tracker, "connect", flaky):
            self.run_until(poll)
        self.assertEqual(len(calls), 3)

    def test_stop_checkpoints_and_drops_unfinished_write(self):
        def poll(db, stop):
            db.execute("INSERT INTO meta VALUES ('half', 'done')")
            stop(signal.SIGTERM, None)
            raise OSError("cut off")

        self.run_until(poll)
        wal = Path(str(self.path) + "-wal")
        self.assertFalse(wal.exists() and wal.stat().st_size)
        self.assertNotIn("half", tracker.get_meta(self.open()))

    def test_sigterm_ends_run_command_cleanly(self):
        def poll(db, current):
            os.kill(os.getpid(), signal.SIGTERM)
            return None, 3600  # pause() must not sit this out

        for sig in (signal.SIGTERM, signal.SIGINT):
            self.addCleanup(signal.signal, sig, signal.getsignal(sig))
        log_file = self.path.parent / "collector.log"
        with mock.patch.object(tracker, "poll_once", poll), \
                mock.patch.object(tracker.time, "sleep"), \
                contextlib.redirect_stdout(io.StringIO()) as out:
            code = tracker.main(["run", "--db", str(self.path),
                                 "--log-file", str(log_file)])
        self.assertEqual(code, 0)
        self.assertIn("stopped", out.getvalue())
        self.assertRegex(log_file.read_text(),
                         r"(?m)^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ INFO ")


class Logging(FileDbTestCase):
    def test_log_file_is_bounded(self):
        log_file = self.path.parent / "x.log"
        with contextlib.redirect_stdout(io.StringIO()):
            tracker.setup_logging(str(log_file))
            handler = tracker.log.handlers[1]
        self.assertIsInstance(handler, logging.handlers.RotatingFileHandler)
        self.assertEqual((handler.maxBytes, handler.backupCount),
                         (5_000_000, 3))

    def test_unwritable_log_file_is_not_fatal(self):
        with contextlib.redirect_stdout(io.StringIO()) as out:
            tracker.setup_logging("/dev/null/x.log")
        self.assertIn("logging to stdout only", out.getvalue())

    def test_snapshots_are_not_logged(self):
        db = self.open()
        close = datetime.now(timezone.utc) + timedelta(seconds=300)
        market = {"ticker": "A", "close_time": close.isoformat(),
                  "open_time": "", "floor_strike": 1}
        with mock.patch.object(tracker, "fetch_open_market",
                               return_value=market):
            with self.assertLogs("tracker", "INFO"):
                current, _ = tracker.poll_once(db, None)
            with self.assertNoLogs("tracker", "INFO"):
                tracker.poll_once(db, current)


class Stats(unittest.TestCase):
    def trades(self, wins, losses, price=0.60):
        contracts, cost, fee = tracker.simulate_entry(price)
        out = []
        for result in ["yes"] * wins + ["no"] * losses:
            won, _, pnl = tracker.settle_pnl(
                "yes", contracts, cost, fee, result)
            out.append({"won": int(won), "pnl": pnl, "cost": cost, "fee": fee,
                        "price": price, "contracts": contracts,
                        "entry_ts": "2026-12-01T00:00:00+00:00",
                        "closed_at": "2026-12-01T00:15:00Z"})
        return out

    def verdict(self, wins, losses):
        return tracker.verdict(
            "flat", tracker.trade_stats(self.trades(wins, losses)),
            tracker.parse_ts("2026-12-11T00:00:00Z"))

    def test_wilson_interval(self):
        lo, hi = tracker.wilson_interval(50, 100)
        self.assertAlmostEqual(lo, 0.404, places=3)
        self.assertAlmostEqual(hi, 0.596, places=3)
        self.assertLess(tracker.wilson_interval(5, 5)[0], 0.6)

    def test_trades_needed(self):
        self.assertEqual(tracker.trades_needed(0.5, 0.05), 385)

    def test_breakeven_is_price_plus_fee(self):
        s = tracker.trade_stats(self.trades(1, 1))
        self.assertAlmostEqual(s["breakeven"], 0.60 + 0.07 * 0.6 * 0.4,
                               places=3)

    def test_equity_curve_accumulates(self):
        trades = self.trades(2, 1)
        totals = [total for _, total in tracker.equity_curve(trades)]
        self.assertEqual(totals[0], trades[0]["pnl"])
        self.assertAlmostEqual(totals[-1], sum(t["pnl"] for t in trades))

    def test_never_concludes_on_a_small_sample(self):
        for wins, losses in [(99, 0), (0, 99), (1, 0)]:
            text = self.verdict(wins, losses)
            self.assertIn("too small to conclude", text)
            self.assertNotIn("evidence", text)
        self.assertIn("nothing to conclude", self.verdict(0, 0))

    def test_says_how_much_longer(self):
        # 40 trades in 10 days; breakeven ~61.7% needs ~364 for ±5%.
        self.assertRegex(self.verdict(25, 15),
                         r"roughly 32\d more trades \(~8\d days\) before a ±5%")

    def test_large_samples(self):
        self.assertIn("evidence of a profit", self.verdict(160, 40))
        self.assertIn("LOSES", self.verdict(80, 120))
        self.assertIn("inconclusive", self.verdict(125, 75))

    def test_sparkline(self):
        self.assertEqual(tracker.sparkline([0, 7]), "▁█")
        self.assertEqual(tracker.sparkline([3]), "▁")
        self.assertEqual(len(tracker.sparkline(list(range(500)))), 60)


class Profit(QuarterHourTestCase):
    def output(self, fn, *args):
        with mock.patch("builtins.print") as p:
            fn(*args)
        return "\n".join(str(c.args[0]) if c.args else ""
                         for c in p.call_args_list)

    def record(self, k, result=None):
        """Interval k watched live; traded and settled if result is given."""
        self.see(k)
        ticker = f"KXBTC15M-{k}"
        snap = tracker.record_snapshot(
            self.db, self.kmarket(k, yes_ask_dollars="0.80"),
            self.at(k, -765))
        if result:
            tracker.maybe_enter(self.db, snap)
            self.markets[ticker] = {"result": result}
            # The test's clock may be earlier than the real one or later.
            with mock.patch.object(tracker, "datetime", wraps=datetime) as dt:
                dt.now.side_effect = lambda tz=None: self.at(k, 60)
                tracker.settle_finished(self.db)

    def test_empty_database(self):
        for fn in (tracker.cmd_profit, tracker.cmd_summary):
            self.assertIn("no settled trades yet",
                          self.output(fn, self.db, self.at(0)))
        self.assertEqual(self.output(tracker.cmd_csv, self.db),
                         "date,strategy,cumulative_pnl")

    def test_coverage(self):
        self.record(0)
        self.see(1)        # live, but joined after the entry window
        self.record(5)     # missed 2, 3, 4
        with mock.patch.object(tracker, "api_get", return_value={
                "markets": [self.settled_market(3)]}):
            tracker.backfill_pass(self.db, self.at(4, 600))
        self.record(6)     # still open below
        cov = tracker.coverage(self.db, self.at(5, 60))
        self.assertEqual(
            [cov[k] for k in ("expected", "live", "backfilled", "missed",
                              "watched")], [6, 3, 1, 2, 2])
        # A dead collector's silence counts as missed even before any gap
        # is recorded.
        self.assertEqual(
            tracker.coverage(self.db, self.at(16, 60))["missed"], 12)
        cov = tracker.coverage(self.db, self.at(5, 60), since=self.at(3))
        self.assertEqual((cov["expected"], cov["live"]), (2, 1))

    def test_collector_health(self):
        self.assertIn("no heartbeat",
                      tracker.collector_health(self.db, self.now))
        tracker.heartbeat(self.db, self.now, True)
        for age, word in [(60, "alive"), (3600, "NOT RUNNING")]:
            self.assertIn(word, tracker.collector_health(
                self.db, self.now + timedelta(seconds=age)))

    def test_profit_report(self):
        self.record(0, "yes")
        self.record(1, "no")
        text = self.output(tracker.cmd_profit, self.db, self.at(1, 120))
        for expected in ("SIMULATION ONLY", "2 quarter hours since then: "
                         "2 live (100.0%)", "flat: 2 settled trades, 1 wins",
                         "win rate 50.0%", "next stake $100.00 (streak 0)",
                         "too small to conclude", "Caveats"):
            self.assertIn(expected, text)
        # Won 25 - 1.40 fee, then lost 100 + 1.40.
        self.assertIn("P&L -$77.80", text)

    def test_csv(self):
        self.record(0, "yes")
        self.assertEqual(
            self.output(tracker.cmd_csv, self.db).splitlines()[1],
            f"{self.close(0)},flat,23.60")

    def test_summary_is_last_24_hours(self):
        self.record(0, "yes")
        self.record(1, "yes")
        self.record(97, "no")  # a day after 1; more than a day after 0
        text = self.output(tracker.cmd_summary, self.db, self.at(97, 0))
        self.assertIn("flat: 1 trades, 0 won", text)
        self.assertIn("over n=3 trades", text)
        self.assertIn("Last 24h: 1/96 intervals live", text)

    def test_daily_flag_is_summary(self):
        with mock.patch.object(tracker, "connect"), \
                mock.patch.object(tracker, "cmd_summary") as summary, \
                mock.patch.object(tracker, "cmd_profit") as profit:
            tracker.main(["profit", "--daily"])
            tracker.main(["summary"])
            tracker.main(["profit"])
        self.assertEqual((summary.call_count, profit.call_count), (2, 1))


if __name__ == "__main__":
    unittest.main()
