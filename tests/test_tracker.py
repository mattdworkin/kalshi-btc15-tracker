import io
import sqlite3
import sys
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


if __name__ == "__main__":
    unittest.main()
