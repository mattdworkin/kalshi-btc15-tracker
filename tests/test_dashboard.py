import contextlib
import gzip
import json
import logging
import sqlite3
import sys
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).parent.parent))
import dashboard
import tracker

FLAT, RIDE = tracker.STRATEGIES
# Noon Eastern (EST, UTC-5); an interval closes 12:15 ET.
NOW = datetime(2026, 12, 8, 17, 0, tzinfo=timezone.utc)


def utc(*args):
    return datetime(*args, tzinfo=timezone.utc)


class DbCase(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name) / "tracker.db"
        # Expected "can't read" warnings would only clutter the test output.
        logging.disable(logging.CRITICAL)
        self.addCleanup(logging.disable, logging.NOTSET)

    def create(self):
        self.db = tracker.connect(self.path)
        self.db.execute("PRAGMA synchronous=OFF")  # many small commits below
        self.addCleanup(self.db.close)
        return self.db

    def interval(self, close, result=None, source="live", ticker=None,
                 strike=90000.0):
        ticker = ticker or f"KXBTC15M-{close:%y%m%d%H%M}"
        self.db.execute(
            "INSERT INTO intervals VALUES (?,?,?,?,?,?,?,?)",
            (ticker, tracker.iso(close.timestamp() - 900),
             tracker.iso(close.timestamp()), strike,
             90100.0 if result else None, result, int(bool(result)), source))
        self.db.commit()
        return ticker

    def snapshot(self, ticker, close, remaining, yes_ask=0.55, no_ask=0.47):
        ts = close - timedelta(seconds=remaining)
        self.db.execute(
            "INSERT INTO snapshots (ticker, ts, seconds_remaining, yes_bid,"
            " yes_ask, no_bid, no_ask, last_price, floor_strike)"
            " VALUES (?,?,?,?,?,?,?,?,?)",
            (ticker, ts.isoformat(), remaining, round(1 - no_ask, 2), yes_ask,
             round(1 - yes_ask, 2), no_ask, yes_ask, 90000.0))
        self.db.commit()

    def trade(self, strategy, ticker, close, won=None, pnl=None, streak=0,
              price=0.6, contracts=100):
        self.db.execute(
            "INSERT INTO trades (strategy, ticker, side, entry_ts,"
            " seconds_remaining, stake, ride_streak, price, contracts, cost,"
            " fee, settled, won, payout, pnl)"
            " VALUES (?,?,'yes',?,770,100,?,?,?,?,2,?,?,?,?)",
            (strategy, ticker, (close - timedelta(seconds=770)).isoformat(),
             streak, price, contracts, price * contracts,
             int(won is not None), None if won is None else int(won),
             None if won is None else float(contracts if won else 0), pnl))
        self.db.commit()

    def settled(self, strategy, close, won, pnl):
        ticker = f"KXBTC15M-{close:%y%m%d%H%M}"
        if not self.db.execute("SELECT 1 FROM intervals WHERE ticker=?",
                               (ticker,)).fetchone():
            self.interval(close, "yes" if won else "no", ticker=ticker)
        self.trade(strategy, ticker, close, won, pnl)

    def state(self, now=NOW, **kwargs):
        with contextlib.closing(dashboard.open_readonly(self.path)) as db:
            state = dashboard.build_state(db, now, **kwargs)
        json.dumps(state, allow_nan=False)  # must always be valid JSON
        return state


class WindowPhase(unittest.TestCase):
    def test_boundaries_match_the_collector(self):
        for remaining, phase in [(900, "before"), (780.1, "before"),
                                 (780, "in"), (750, "in"), (749.9, "passed"),
                                 (0.1, "passed"), (0, "closed"),
                                 (-60, "closed")]:
            self.assertEqual(dashboard.window_phase(FLAT, remaining), phase)
            self.assertEqual(
                tracker.entry_signal(FLAT, remaining, 0.9, 0.1) is not None,
                phase == "in")

    def test_result_means_settled(self):
        self.assertEqual(dashboard.window_phase(FLAT, -60, "no"), "settled")


class EntryStatus(unittest.TestCase):
    def check(self, phase, met=None, seen=5, best=0.55, pending=False):
        return dashboard.entry_status(RIDE, phase, None, met, seen, best,
                                      pending)

    def test_waiting(self):
        self.assertEqual(self.check("before")[0], "waiting")
        state, text = self.check("in", met=False)
        self.assertEqual(state, "waiting")
        self.assertIn("60%", text)
        self.assertIn("threshold met", self.check("in", met=True)[1])
        self.assertIn("no current price", self.check("in")[1])
        self.assertIn("previous trade",
                      self.check("in", met=True, pending=True)[1])

    def test_sitting_out_says_why(self):
        for phase in ("passed", "closed", "settled"):
            state, text = self.check(phase)
            self.assertEqual(state, "sitting_out")
            self.assertIn("best 55%", text)
        self.assertIn("not recorded", self.check("passed", seen=0)[1])
        # The price was there but ride couldn't size the entry: don't claim
        # that the threshold wasn't reached.
        self.assertNotIn("reached", self.check("passed", best=0.7)[1])


    def test_corrupt_trade_row_does_not_crash_the_state(self):
        good = {"side": "yes", "contracts": 7, "price": 0.64}
        self.assertEqual(
            dashboard.entry_status(RIDE, "in", good, True, 5, 0.64, False),
            ("entered", "YES \u00b7 7 contracts @ 64%"))
        for bad in ({**good, "side": None}, {**good, "price": None},
                    {**good, "price": float("nan")},
                    {**good, "contracts": None}, {**good, "contracts": 0}):
            state, text = dashboard.entry_status(
                RIDE, "in", bad, True, 5, 0.64, False)
            self.assertEqual(state, "entered")
            self.assertIn("unavailable", text)


class LiveInterval(DbCase):
    def setUp(self):
        super().setUp()
        self.create()

    def live(self, remaining, **snap):
        """The live panel with `remaining` seconds left and a fresh price."""
        close = NOW + timedelta(seconds=remaining)
        ticker = self.interval(close)
        if snap:
            self.snapshot(ticker, close, remaining, **snap)
        return self.state()["live"]

    def test_before_window(self):
        live = self.live(850, yes_ask=0.7, no_ask=0.32)
        self.assertEqual(live["remaining"], 850)
        self.assertEqual(live["strike"], 90000.0)
        self.assertTrue(live["prices"]["fresh"])
        self.assertAlmostEqual(live["prices"]["implied_yes"], 0.69)
        for s in live["strategies"]:
            self.assertEqual((s["phase"], s["state"]), ("before", "waiting"))
            self.assertIsNone(s["threshold_met"])

    def test_in_window_threshold(self):
        live = self.live(765, yes_ask=0.42, no_ask=0.60)
        self.assertEqual([s["threshold_met"] for s in live["strategies"]],
                         [True, True])

    def test_in_window_below_threshold(self):
        live = self.live(765, yes_ask=0.43, no_ask=0.59)
        self.assertEqual([s["threshold_met"] for s in live["strategies"]],
                         [False, False])

    def test_stale_price_is_not_current(self):
        close = NOW + timedelta(seconds=765)
        ticker = self.interval(close)
        self.snapshot(ticker, close, 765 + 60, yes_ask=0.9, no_ask=0.12)
        live = self.state()["live"]
        self.assertFalse(live["prices"]["fresh"])
        self.assertIsNone(live["strategies"][0]["threshold_met"])

    def test_entered_and_sitting_out(self):
        close = NOW + timedelta(seconds=600)
        ticker = self.interval(close)
        self.snapshot(ticker, close, 770, yes_ask=0.6, no_ask=0.42)
        self.trade("flat", ticker, close)
        flat, ride = self.state()["live"]["strategies"]
        self.assertEqual(flat["state"], "entered")
        self.assertEqual(flat["trade"]["contracts"], 100)
        self.assertEqual(flat["text"], "YES · 100 contracts @ 60%")
        self.assertEqual(ride["state"], "sitting_out")

    def test_no_snapshots(self):
        live = self.live(600)
        self.assertIsNone(live["prices"])
        self.assertEqual(live["path"], [])
        self.assertIn("not recorded", live["strategies"][0]["text"])

    def test_backfilled_interval_is_never_live(self):
        close = NOW - timedelta(minutes=30)
        ticker = self.interval(close, "yes")
        self.interval(NOW - timedelta(minutes=15), "no", source="backfill")
        live = self.state()["live"]
        self.assertEqual(live["ticker"], ticker)
        self.assertEqual(live["strategies"][0]["phase"], "settled")

    def test_path_is_downsampled(self):
        close = NOW + timedelta(seconds=10)
        ticker = self.interval(close)
        for remaining in range(890, 10, -1):
            self.snapshot(ticker, close, remaining)
        path = self.state()["live"]["path"]
        self.assertEqual(len(path), dashboard.MAX_POINTS)
        self.assertEqual((path[0][0], path[-1][0]), (10, 889))


class Periods(DbCase):
    def test_starts_at_eastern_midnight(self):
        starts = dashboard.period_starts(NOW)
        self.assertEqual(starts["today"], utc(2026, 12, 8, 5).timestamp())
        self.assertEqual(starts["week"], utc(2026, 12, 2, 5).timestamp())
        # 03:00 UTC is still the previous day in New York.
        self.assertEqual(
            dashboard.period_starts(utc(2026, 12, 8, 3))["today"],
            utc(2026, 12, 7, 5).timestamp())

    def test_daylight_saving(self):
        # Clocks went back on 2026-11-01: the week starts in EDT (UTC-4).
        starts = dashboard.period_starts(utc(2026, 11, 3, 17))
        self.assertEqual(starts["today"], utc(2026, 11, 3, 5).timestamp())
        self.assertEqual(starts["week"], utc(2026, 10, 28, 4).timestamp())

    def test_aggregation_boundaries(self):
        self.create()
        self.settled("flat", utc(2026, 12, 8, 5, 15), True, 38.0)   # today
        self.settled("flat", utc(2026, 12, 8, 5, 0), False, -62.0)  # midnight
        self.settled("flat", utc(2026, 12, 8, 4, 45), True, 38.0)   # yesterday
        self.settled("flat", utc(2026, 12, 2, 5, 0), True, 38.0)    # week start
        self.settled("flat", utc(2026, 12, 2, 4, 45), False, -62.0)  # older
        flat, ride = self.state()["strategies"]
        p = flat["periods"]
        self.assertEqual([p[k]["n"] for k in ("today", "week", "all")],
                         [2, 4, 5])
        self.assertEqual([p[k]["wins"] for k in ("today", "week", "all")],
                         [1, 3, 3])
        self.assertAlmostEqual(p["today"]["pnl"], -24.0)
        self.assertAlmostEqual(p["week"]["pnl"], 52.0)
        self.assertAlmostEqual(p["all"]["pnl"], -10.0)
        self.assertEqual(p["today"]["rate"], 0.5)
        self.assertAlmostEqual(p["today"]["roi"], -24 / 124)
        self.assertEqual(ride["periods"]["all"]["n"], 0)

    def test_agrees_with_the_profit_report(self):
        db = self.create()
        for i in range(7):
            self.settled("flat", NOW - timedelta(minutes=15 * (7 - i)),
                         i % 2 == 0, 38.0 if i % 2 == 0 else -62.0)
        flat = self.state()["strategies"][0]
        trades = tracker.settled_trades(db, "flat")
        want = tracker.trade_stats(trades)
        for k in ("n", "wins", "pnl", "staked", "rate", "breakeven"):
            self.assertAlmostEqual(flat["periods"]["all"][k], want[k])
        self.assertEqual(flat["verdict"], tracker.verdict("flat", want, NOW))
        self.assertEqual([p[1] for p in flat["curve"]],
                         [total for _, total in tracker.equity_curve(trades)])
        self.assertAlmostEqual(flat["curve"][-1][2], 4 / 7, places=4)

    def test_curve_is_thinned_and_keeps_the_latest(self):
        self.create()
        for i in range(450):
            self.settled("flat", NOW - timedelta(minutes=15 * (450 - i)),
                         True, 1.0)
        curve = self.state()["strategies"][0]["curve"]
        self.assertLessEqual(len(curve), dashboard.MAX_POINTS)
        self.assertGreater(len(curve), 100)
        self.assertEqual(curve[-1][1], 450.0)
        self.assertEqual(curve[-1][3], 450)

    def test_open_trades_and_ride_stake(self):
        self.create()
        self.settled("ride", NOW - timedelta(minutes=15), True, 38.0)
        ride = self.state()["strategies"][1]
        self.assertEqual((ride["next_stake"], ride["streak"]), (100.0, 1))
        close = NOW + timedelta(seconds=600)
        self.trade("ride", self.interval(close), close)
        ride = self.state()["strategies"][1]
        self.assertIsNone(ride["next_stake"])
        self.assertEqual(ride["open_count"], 1)
        self.assertEqual(ride["periods"]["all"]["n"], 1)  # settled only

    def test_cache_notices_settlements_and_midnight(self):
        self.create()
        cache = {}
        close = utc(2026, 12, 8, 16, 45)
        ticker = self.interval(close, "yes")
        self.trade("flat", ticker, close)

        def today(now=NOW):
            s = self.state(now, cache=cache)["strategies"][0]
            return s["periods"]["today"]["n"]

        self.assertEqual(today(), 0)
        self.db.execute("UPDATE trades SET settled=1, won=1, pnl=38")
        self.db.commit()
        self.assertEqual(today(), 1)
        self.assertEqual(today(NOW + timedelta(days=1)), 0)


class Health(DbCase):
    def test_coverage_matches_tracker(self):
        db = self.create()
        for minutes in (120, 105, 60, 15):
            close = NOW - timedelta(minutes=minutes)
            ticker = self.interval(close, "yes")
            if minutes != 60:
                self.snapshot(ticker, close, 765)
        self.interval(NOW - timedelta(minutes=90), "no", source="backfill")
        self.interval(NOW + timedelta(minutes=15))  # still open
        got, want = dashboard.coverage(db, NOW), tracker.coverage(db, NOW)
        want.pop("last")
        self.assertEqual(got, want)
        self.assertEqual((got["live"], got["backfilled"], got["missed"]),
                         (4, 1, 4))

    def test_collector_status(self):
        db = self.create()

        def status(age, disabled=False):
            tracker.set_meta(db, last_poll_ts=(
                NOW - timedelta(seconds=age)).isoformat())
            return dashboard.collector_status(db, NOW, disabled)["status"]

        self.assertEqual(dashboard.collector_status(db, NOW, False)["status"],
                         "none")
        self.assertEqual(status(20), "alive")
        self.assertEqual(status(200), "delayed")
        self.assertEqual(status(400), "down")
        self.assertEqual(status(400, disabled=True), "disabled")

    def test_alert(self):
        db = self.create()
        self.assertEqual(self.state()["alert"]["title"],
                         "Nothing collected yet")
        self.assertFalse(self.state()["alert"]["stale"])
        for age, disabled, level, word in [
                (20, False, None, ""), (200, False, "warn", "delayed"),
                (400, False, "bad", "DOWN"), (400, True, "warn", "off")]:
            beat = NOW - timedelta(seconds=age)
            tracker.set_meta(db, last_poll_ts=beat.isoformat())
            alert = self.state(disabled=disabled)["alert"]
            if level is None:
                self.assertIsNone(alert)
                continue
            self.assertEqual((alert["level"], alert["since"]),
                             (level, beat.timestamp()))
            self.assertIn(word, alert["title"])
            self.assertFalse(alert["stale"])

    def test_disabled_marker(self):
        self.create()
        (self.path.parent / "collector.disabled").touch()
        state = dashboard.StateSource(self.path).get()
        self.assertTrue(state["ready"])  # history is still served
        self.assertEqual(state["collector"]["status"], "disabled")

    def test_tables(self):
        self.create()
        self.settled("flat", NOW - timedelta(minutes=30), True, 38.0)
        self.interval(NOW - timedelta(minutes=15), "no", source="backfill")
        state = self.state()
        self.assertEqual([(i["result"], i["source"])
                          for i in state["intervals"]],
                         [("no", "backfill"), ("yes", "live")])
        self.assertEqual([(t["won"], t["pnl"]) for t in state["trades"]],
                         [(True, 38.0)])


class NotReady(DbCase):
    def test_empty_database(self):
        self.create()
        state = self.state()
        self.assertTrue(state["ready"])
        self.assertIsNone(state["live"])
        self.assertIsNone(state["coverage"])
        self.assertEqual((state["intervals"], state["trades"]), ([], []))
        for card in state["strategies"]:
            self.assertEqual(card["curve"], [])
            self.assertIsNone(card["periods"]["all"]["rate"])
            self.assertIsNone(card["periods"]["all"]["roi"])

    def test_missing_database_is_not_created(self):
        state = dashboard.StateSource(self.path).get()
        self.assertFalse(state["ready"])
        self.assertEqual(state["reason"], "no_data")
        self.assertIn("has not written yet", state["message"])
        self.assertFalse(self.path.exists())

    def test_no_tables_yet(self):
        sqlite3.connect(self.path).close()
        self.path.touch()
        state = dashboard.StateSource(self.path).get()
        self.assertEqual((state["ready"], state["reason"]),
                         (False, "no_data"))

    def test_locked_and_corrupt(self):
        self.path.touch()
        locked = sqlite3.OperationalError("database is locked")
        self.assertEqual(
            dashboard.not_ready(self.path, locked, NOW)["reason"], "locked")
        self.path.write_bytes(b"not a database" * 100)
        state = dashboard.StateSource(self.path).get()
        self.assertEqual(state["reason"], "unreadable")

    def test_connection_cannot_write(self):
        self.create()
        with contextlib.closing(dashboard.open_readonly(self.path)) as db:
            with self.assertRaises(sqlite3.OperationalError):
                db.execute("INSERT INTO meta VALUES ('a', 'b')")

    def test_reader_does_not_block_the_collector(self):
        self.create()
        with contextlib.closing(dashboard.open_readonly(self.path)) as db:
            db.execute("BEGIN")
            db.execute("SELECT * FROM meta").fetchall()
            tracker.set_meta(self.db, version="x")  # would raise if blocked

    def test_readable_with_the_collector_stopped(self):
        # Closing the last connection removes the -wal and -shm files.
        tracker.connect(self.path).close()
        self.assertTrue(dashboard.StateSource(self.path).get()["ready"])


class AcceptsGzip(unittest.TestCase):
    def test_explicit_and_wildcard(self):
        for header, expected in [
                ("gzip", True), ("GZIP", True), ("gzip;q=0", False),
                ("br, gzip;q=0.5", True), ("br", False), ("", False),
                # '*' allows encodings not listed explicitly...
                ("*", True), ("*;q=0", False), ("br, *;q=0.5", True),
                # ...but an explicit gzip entry beats the wildcard.
                ("*;q=1, gzip;q=0", False), ("gzip;q=0, *;q=1", False),
                ("*;q=0, gzip", True)]:
            self.assertEqual(dashboard.accepts_gzip(header), expected, header)


class ImpliedYes(unittest.TestCase):
    def snap(self, bid, ask, last):
        return {"yes_bid": bid, "yes_ask": ask, "last_price": last}

    def test_midpoint_and_wide_spread_fallback_unchanged(self):
        self.assertAlmostEqual(
            dashboard.implied_yes(self.snap(0.68, 0.70, 0.60)), 0.69)
        self.assertEqual(
            dashboard.implied_yes(self.snap(0.10, 0.90, 0.42)), 0.42)
        self.assertEqual(
            dashboard.implied_yes(self.snap(None, None, 0.42)), 0.42)
        self.assertIsNone(dashboard.implied_yes(self.snap(None, None, None)))

    def test_crossed_or_corrupt_quotes_fall_back(self):
        # Crossed book: the old midpoint (0.5) was a price nobody quoted.
        self.assertEqual(
            dashboard.implied_yes(self.snap(0.90, 0.10, 0.42)), 0.42)
        for bid, ask in [(float("inf"), 0.70), (0.68, float("nan")),
                         (-0.10, 0.70), (0.68, 1.70), ("x", 0.70)]:
            self.assertEqual(
                dashboard.implied_yes(self.snap(bid, ask, 0.42)), 0.42,
                (bid, ask))
        # A corrupt last trade yields None, not a non-finite state value.
        for last in (float("nan"), float("inf"), 1.5, "x"):
            self.assertIsNone(
                dashboard.implied_yes(self.snap(None, None, last)), last)


class AsJson(unittest.TestCase):
    def test_non_finite_values_raise_instead_of_emitting_invalid_json(self):
        # json.dumps defaults to bare NaN/Infinity tokens, which
        # JSON.parse rejects; as_json must refuse them so the handler
        # serves its 500 JSON error instead of an unparseable body.
        for bad in (float("nan"), float("inf"), float("-inf")):
            with self.assertRaises(ValueError):
                dashboard.as_json({"value": bad})
        status, kind, body = dashboard.as_json({"value": 1.5}, 201)
        self.assertEqual(status, 201)
        self.assertEqual(json.loads(body), {"value": 1.5})


class Http(DbCase):
    def setUp(self):
        super().setUp()
        self.source = dashboard.StateSource(self.path)
        server = dashboard.Server(("127.0.0.1", 0), self.source)
        thread = threading.Thread(target=server.serve_forever,
                                  kwargs={"poll_interval": 0.02})
        thread.start()
        self.addCleanup(thread.join)
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        self.base = f"http://127.0.0.1:{server.server_address[1]}"
        # Loopback only, whatever proxy the environment configures.
        self.opener = urllib.request.build_opener(
            urllib.request.ProxyHandler({}))

    def get(self, path, **headers):
        req = urllib.request.Request(self.base + path, headers=headers)
        try:
            with self.opener.open(req, timeout=10) as r:
                return r.status, r.headers, r.read()
        except urllib.error.HTTPError as e:
            with e:
                return e.code, e.headers, e.read()

    def test_page_is_self_contained(self):
        status, headers, body = self.get("/")
        self.assertEqual(status, 200)
        self.assertIn("text/html", headers["Content-Type"])
        page = body.decode()
        self.assertIn("SIMULATION ONLY", page)
        self.assertIn("frame-ancestors 'none'",
                      headers["Content-Security-Policy"])
        self.assertEqual(headers["Referrer-Policy"], "no-referrer")
        for external in ("https://", "src=", "@import", "url("):
            self.assertNotIn(external, page)

    def test_state_and_health(self):
        self.create()
        status, _, body = self.get("/api/state")
        self.assertEqual(status, 200)
        self.assertTrue(json.loads(body)["ready"])
        status, _, body = self.get("/api/health?x=1")
        self.assertEqual(status, 200)
        self.assertEqual(json.loads(body)["collector"], "none")

    def test_missing_database(self):
        status, _, body = self.get("/api/state")
        self.assertEqual(status, 200)
        self.assertFalse(json.loads(body)["ready"])
        status, _, body = self.get("/api/health")
        self.assertEqual(status, 200)
        self.assertFalse(json.loads(body)["database"])

    def test_gzip(self):
        _, headers, body = self.get("/api/state", **{"Accept-Encoding": "gzip"})
        self.assertEqual(headers["Content-Encoding"], "gzip")
        self.assertIn("ready", json.loads(gzip.decompress(body)))

    def test_not_found(self):
        for path in ("/data/tracker.db", "/../tracker.py", "/api"):
            self.assertEqual(self.get(path)[0], 404)

    def test_write_methods_get_405_json(self):
        # TRACE/CONNECT and anything else, not just the common writes:
        # no method gets the default 501 HTML page.
        for method in ("POST", "PUT", "PATCH", "DELETE", "OPTIONS",
                       "TRACE", "CONNECT", "BREW"):
            req = urllib.request.Request(self.base + "/api/state",
                                         method=method, data=b"{}")
            try:
                with self.opener.open(req, timeout=10) as r:
                    status, headers, body = r.status, r.headers, r.read()
            except urllib.error.HTTPError as e:
                with e:
                    status, headers, body = e.code, e.headers, e.read()
            self.assertEqual(status, 405, method)
            self.assertEqual(headers["Allow"], "GET, HEAD")
            self.assertEqual(headers["X-Content-Type-Options"], "nosniff")
            self.assertEqual(json.loads(body),
                             {"error": "method not allowed"})

    def test_errors_do_not_leak(self):
        self.create()
        with mock.patch.object(dashboard, "build_state",
                               side_effect=RuntimeError("secret")):
            status, _, body = self.get("/api/state")
        self.assertEqual(status, 500)
        self.assertEqual(json.loads(body), {"error": "internal error"})


if __name__ == "__main__":
    unittest.main()
