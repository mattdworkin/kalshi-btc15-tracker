import contextlib
import io
import json
import os
import socket
import sys
import tempfile
import threading
import unittest
from datetime import timedelta
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).parent.parent))
sys.path.insert(0, str(Path(__file__).parent))
import dashboard
import sync_state
import tracker
from test_dashboard import NOW, DbCase

URL = "postgresql://user:hunter2@db.example/x"


class FakePostgres:
    """Stands in for connect(url) and for the connection it returns."""

    def __init__(self, row=None, table=True, error=None):
        self.row, self.table, self.error = row, table, error
        self.calls, self.connects, self.committed = [], 0, False

    def __call__(self, url):
        self.connects += 1
        if self.error:
            raise self.error
        return self

    def __enter__(self):
        return self

    def __exit__(self, kind, *args):
        self.committed = kind is None

    def execute(self, sql, params=None):
        self.calls.append((sql, params))
        return self

    def fetchone(self):
        if "to_regclass" in self.calls[-1][0]:
            return ("kalshi_dashboard_state" if self.table else None,)
        return self.row


class HostedState(DbCase):
    def setUp(self):
        super().setUp()
        db = self.create()
        self.close = NOW + timedelta(seconds=770)  # in the entry window
        ticker = self.interval(self.close)
        self.snapshot(ticker, self.close, 772, yes_ask=0.55)
        tracker.set_meta(db, last_poll_ts=(
            NOW - timedelta(seconds=10)).isoformat())
        self.stored = self.state()

    def after(self, seconds):
        before = json.dumps(self.stored)
        state = dashboard.hosted_state(
            self.stored, NOW.timestamp(), NOW.timestamp() + seconds)
        self.assertEqual(json.dumps(self.stored), before)  # it's cached
        return state

    def test_just_synced_is_unchanged(self):
        state = self.after(0)
        self.assertEqual(state.pop("hosted"), {
            "synced_at": NOW.timestamp(), "sync_age_seconds": 0,
            "collector_at_sync": "alive", "new_day": False})
        self.assertEqual(state, self.stored)

    def test_clock(self):
        state = self.after(100)
        self.assertEqual(state["server_now"], NOW.timestamp() + 100)
        self.assertEqual(state["hosted"]["sync_age_seconds"], 100)
        self.assertEqual(state["live"]["remaining"], 670)
        self.assertEqual(self.after(-5)["hosted"]["sync_age_seconds"], 0)

    def test_collector_status(self):
        for seconds, status in [(80, "alive"), (81, "delayed"),
                                (290, "delayed"), (291, "down")]:
            c = self.after(seconds)["collector"]
            self.assertEqual((c["heartbeat_age"], c["status"]),
                             (seconds + 10, status))

    def test_no_alert_between_normal_syncs(self):
        # The heartbeat is old by now, but only for want of a sync.
        for seconds in (0, 400, 900, 1200):
            self.assertIsNone(self.after(seconds)["alert"])

    def test_overdue_sync_is_stale(self):
        alert = self.after(66 * 60)["alert"]
        self.assertEqual((alert["level"], alert["since"]),
                         ("bad", NOW.timestamp()))
        self.assertIn("STALE", alert["title"])
        self.assertTrue(alert["stale"])

    def test_collector_down_at_the_sync(self):
        beat = NOW.timestamp() - 1000
        self.stored["collector"].update(status="down", heartbeat=beat)
        del self.stored["alert"]  # as synced by an older version
        alert = self.after(10)["alert"]
        self.assertEqual((alert["level"], alert["since"]), ("bad", beat))
        self.assertIn("COLLECTOR DOWN", alert["title"])
        self.assertFalse(alert["stale"])
        alert = self.after(5000)["alert"]
        self.assertEqual(alert["since"], beat)
        self.assertIn("STALE", alert["title"])
        self.assertTrue(alert["stale"])

    def test_new_eastern_day_since_the_sync(self):
        # NOW is noon ET.
        self.assertFalse(self.after(12 * 3600 - 1)["hosted"]["new_day"])
        self.assertTrue(self.after(12 * 3600)["hosted"]["new_day"])

    def test_slow_reload_serves_the_row_it_has(self):
        postgres = FakePostgres((self.stored, NOW))
        source = dashboard.HostedSource(URL, postgres)
        self.assertTrue(source.get()["ready"])
        go = threading.Event()
        self.addCleanup(go.set)

        def slow(url):
            go.wait(10)
            return postgres

        source.connect = slow
        with mock.patch.object(dashboard, "HOSTED_CACHE_SECONDS", 0), \
                mock.patch.object(dashboard, "HOSTED_WAIT_SECONDS", 0.01):
            self.assertTrue(source.get()["ready"])
            loader = source.loader
        go.set()
        loader.join(10)

    def test_disabled_and_none_are_kept(self):
        self.stored["collector"]["status"] = "disabled"
        self.assertEqual(self.after(0)["collector"]["status"], "disabled")
        self.stored["collector"].update(status="none", heartbeat=None,
                                        heartbeat_age=None)
        c = self.after(500)["collector"]
        self.assertEqual((c["status"], c["heartbeat_age"]), ("none", None))

    def test_prices_go_stale(self):
        for seconds, fresh in [(43, True), (44, False)]:
            live = self.after(seconds)["live"]
            self.assertIs(live["prices"]["fresh"], fresh)
        # However new, they aren't current once the interval is over.
        self.stored["live"]["prices"]["ts"] = self.close.timestamp()
        self.assertTrue(self.after(769)["live"]["prices"]["fresh"])
        self.assertFalse(self.after(770)["live"]["prices"]["fresh"])

    def test_phases(self):
        for seconds, phase in [(20, "in"), (21, "passed"), (770, "closed")]:
            for s in self.after(seconds)["live"]["strategies"]:
                self.assertEqual(s["phase"], phase)
                self.assertIs(s["threshold_met"],
                              False if phase == "in" else None)
                # What was being waited for may have happened since.
                self.assertEqual("not known" in s["text"], phase != "in")
        self.stored["live"]["result"] = "yes"
        self.assertEqual(
            self.after(900)["live"]["strategies"][0]["phase"], "settled")

    def test_entry_is_kept(self):
        s = self.stored["live"]["strategies"][0]
        s.update(state="entered", text="YES")
        got = self.after(900)["live"]["strategies"][0]
        self.assertEqual((got["state"], got["text"]), ("entered", "YES"))

    def test_nothing_recorded(self):
        self.stored["live"] = None
        self.assertIsNone(self.after(100)["live"])

    def test_no_prices(self):
        self.stored["live"]["prices"] = None
        self.assertIsNone(self.after(0)["live"]["prices"])

    def test_source_serves_and_caches_the_row(self):
        postgres = FakePostgres((self.stored, NOW))
        source = dashboard.HostedSource(URL, postgres)
        with mock.patch("time.time", return_value=NOW.timestamp() + 300):
            state = source.get()
            source.get()
        self.assertEqual(postgres.connects, 1)
        self.assertTrue(state["ready"])
        self.assertEqual(state["hosted"]["sync_age_seconds"], 300)
        health = dashboard.health(state)
        self.assertTrue(health["database"])
        self.assertEqual(health["collector"], "down")
        self.assertEqual(health["sync_age_seconds"], 300)

    def test_losing_postgres_drops_the_row(self):
        postgres = FakePostgres((self.stored, NOW))
        source = dashboard.HostedSource(URL, postgres)
        with mock.patch.object(dashboard, "HOSTED_CACHE_SECONDS", 0):
            self.assertTrue(source.get()["ready"])
            postgres.error = OSError()
            self.assertFalse(source.get()["ready"])
            postgres.error = None
            self.assertTrue(source.get()["ready"])


class HostedNotReady(DbCase):
    def check(self, reason, **kwargs):
        state = dashboard.HostedSource(URL, FakePostgres(**kwargs)).get()
        self.assertEqual((state["ready"], state["reason"]), (False, reason))
        self.assertNotIn("strategies", state)
        health = dashboard.health(state)
        self.assertEqual((health["ok"], health["database"]), (True, False))
        self.assertNotIn("hunter2", json.dumps([state, health]))
        return state

    def test_no_row(self):
        self.assertIn("Nothing has been synced",
                      self.check("no_data")["message"])

    def test_no_table(self):
        self.check("no_data", table=False)

    def test_unreachable(self):
        state = self.check("unreachable", error=OSError(URL))
        self.assertIn("can't be reached", state["message"])

    def test_slow_postgres_does_not_hold_up_requests(self):
        go = threading.Event()
        self.addCleanup(go.set)

        def connect(url):
            go.wait(10)
            raise OSError

        source = dashboard.HostedSource(URL, connect)
        with mock.patch.object(dashboard, "HOSTED_WAIT_SECONDS", 0.01):
            self.assertEqual(source.get()["reason"], "unreachable")
            self.assertEqual(source.get()["reason"], "unreachable")
        loader = source.loader
        go.set()
        loader.join(10)

    def test_mode_follows_the_environment(self):
        for url, kind in [(URL, dashboard.HostedSource),
                          ("", dashboard.StateSource)]:
            with mock.patch.dict(os.environ, {"DATABASE_URL": url}), \
                    mock.patch.dict(sys.modules, {"psycopg": mock.Mock()}), \
                    mock.patch("logging.basicConfig"), \
                    mock.patch.object(dashboard, "Server",
                                      side_effect=OSError) as server, \
                    contextlib.redirect_stderr(io.StringIO()):
                dashboard.main(["--db", str(self.path)])
            self.assertIsInstance(server.call_args[0][1], kind)


class Sync(DbCase):
    def test_upsert(self):
        db = self.create()
        self.snapshot(self.interval(NOW), NOW, 765)
        tracker.set_meta(db, last_poll_ts=NOW.isoformat())
        postgres = FakePostgres()
        with mock.patch.object(sync_state.log, "info") as info:
            sync_state.sync(dashboard.StateSource(self.path), URL, postgres)
        self.assertNotIn("hunter2", str(info.call_args))
        self.assertTrue(postgres.committed)
        (create, _), (upsert, (body, synced_at)) = postgres.calls
        self.assertIn("CREATE TABLE IF NOT EXISTS kalshi_dashboard_state",
                      create)
        self.assertIn("ON CONFLICT (id) DO UPDATE", upsert)
        state = json.loads(body)
        self.assertTrue(state["ready"])
        self.assertEqual(state["collector"]["snapshots"], 1)
        self.assertEqual(state["synced_at"], state["server_now"])
        self.assertAlmostEqual(synced_at.timestamp(), state["synced_at"],
                               places=5)
        # What was written is what the public copy can show.
        hosted = dashboard.HostedSource(URL, FakePostgres((state, synced_at)))
        self.assertTrue(hosted.get()["ready"])

    def test_unreadable_database_keeps_the_last_copy(self):
        postgres = FakePostgres()
        self.assertFalse(sync_state.try_sync(
            dashboard.StateSource(self.path), URL, postgres))
        self.assertEqual(postgres.connects, 0)
        self.assertFalse(self.path.exists())

    def test_errors_are_survived_and_not_quoted(self):
        self.create()
        with mock.patch.object(sync_state.log, "warning") as warning:
            self.assertFalse(sync_state.try_sync(
                dashboard.StateSource(self.path), URL,
                FakePostgres(error=RuntimeError(URL))))
        self.assertIn("RuntimeError", str(warning.call_args))
        self.assertNotIn("hunter2", str(warning.call_args))

    def test_backoff(self):
        self.assertEqual([sync_state.retry_delay(n, 900)
                          for n in (0, 1, 2, 6, 10 ** 6)],
                         [900, 30, 60, 900, 900])
        self.assertEqual(sync_state.retry_delay(5, 1), 30)


class Config(unittest.TestCase):
    def load(self, text, **environ):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "sync.env"
            path.write_text(text)
            sync_state.load_env(path, environ)
        return environ

    def test_parsing(self):
        self.assertEqual(self.load(
            "# comment\n\n#X=1\nnonsense\n"
            "DATABASE_URL=postgresql://h/x?sslmode=require&a=b\n"
            " B = 'two words' \nC=\"\n"),
            {"DATABASE_URL": "postgresql://h/x?sslmode=require&a=b",
             "B": "two words", "C": '"'})

    def test_export_prefix(self):
        self.assertEqual(
            self.load("export A=one\nexport\tB='two words'\nC=three"),
            {"A": "one", "B": "two words", "C": "three"})

    def test_bom_and_empty_key(self):
        # A UTF-8 BOM must not glue itself to the first key (silently
        # ignoring that setting), and "=orphan" must not register "".
        self.assertEqual(
            self.load("\ufeffA=one\n=orphan\nB=two"),
            {"A": "one", "B": "two"})

    def test_environment_wins(self):
        self.assertEqual(self.load("A=file\nB=file", A="real"),
                         {"A": "real", "B": "file"})

    def test_missing_file(self):
        sync_state.load_env("/nonexistent/sync.env", {})

    def test_url_choice(self):
        self.assertEqual(sync_state.database_url(
            {"KALSHI_DATABASE_URL": "k", "DATABASE_URL": "d"}), "k")
        self.assertEqual(sync_state.database_url({"DATABASE_URL": "d"}), "d")

    def test_proxy_url_spellings(self):
        for key in ("https_proxy", "HTTPS_PROXY", "http_proxy",
                    "HTTP_PROXY"):
            self.assertEqual(
                sync_state.proxy_url({key: "http://p:3128"}),
                "http://p:3128", key)
        self.assertIsNone(sync_state.proxy_url({}))
        # Existing precedence is unchanged when several are set.
        self.assertEqual(
            sync_state.proxy_url({"HTTP_PROXY": "http://upper:1",
                                  "https_proxy": "http://lower:2"}),
            "http://lower:2")

    def run_main(self, env, **modules):
        with mock.patch.dict(os.environ, env, clear=True), \
                mock.patch.dict(sys.modules, modules), \
                mock.patch("logging.basicConfig"), \
                mock.patch.object(sync_state, "ENV_PATH",
                                  Path("/nonexistent")), \
                contextlib.redirect_stderr(io.StringIO()) as err:
            return sync_state.main(["--once"]), err.getvalue()

    def test_clear_errors(self):
        code, err = self.run_main({})
        self.assertEqual(code, 2)
        self.assertIn("DATABASE_URL", err)
        code, err = self.run_main({"DATABASE_URL": URL}, psycopg=None)
        self.assertEqual(code, 2)
        self.assertIn("psycopg isn't installed", err)
        self.assertNotIn("hunter2", err)

    def test_non_utf8_env_file_is_a_clear_error(self):
        # A sync.env saved as latin-1/UTF-16 must exit 2 with a clear
        # message, not crash: UnicodeDecodeError is not an OSError.
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "sync.env"
            path.write_bytes("DATABASE_URL=postgresql://h/café\n"
                             .encode("latin-1"))
            with mock.patch.dict(os.environ, {}, clear=True), \
                    mock.patch.object(sync_state, "ENV_PATH", path), \
                    contextlib.redirect_stderr(io.StringIO()) as err:
                code = sync_state.main(["--once"])
        self.assertEqual(code, 2)
        self.assertIn("isn't valid UTF-8", err.getvalue())


class Tunnel(unittest.TestCase):
    def proxy(self, reply):
        """A one-connection fake proxy, on loopback, that then echoes."""
        server = socket.create_server(("127.0.0.1", 0))
        self.addCleanup(server.close)
        self.request = b""

        def serve():
            with server.accept()[0] as s:
                s.settimeout(5)
                while not self.request.endswith(b"\r\n\r\n"):
                    self.request += s.recv(4096)
                s.sendall(reply)
                with contextlib.suppress(OSError):
                    while data := s.recv(4096):
                        s.sendall(data)

        thread = threading.Thread(target=serve, daemon=True)
        thread.start()
        self.addCleanup(thread.join, 10)
        return f"http://me:p%40ss@127.0.0.1:{server.getsockname()[1]}"

    def test_relays_both_ways(self):
        proxy = self.proxy(b"HTTP/1.1 200 OK\r\n\r\n")
        with sync_state.tunnel("db.example", 5432, proxy) as port:
            with socket.create_connection(("127.0.0.1", port), 5) as s:
                s.sendall(b"hello")
                self.assertEqual(s.recv(100), b"hello")
        self.assertTrue(self.request.startswith(b"CONNECT db.example:5432 "))
        self.assertIn(b"Basic bWU6cEBzcw==", self.request)

    def test_refusal(self):
        proxy = self.proxy(b"HTTP/1.1 403 Forbidden\r\n\r\nno")
        with self.assertRaisesRegex(sync_state.SyncError, "403"):
            with sync_state.tunnel("db.example", 5432, proxy):
                self.fail("connected")

    def test_connect_uses_a_tunnel_only_with_a_proxy(self):
        for env, kwargs in [
                ({}, {}),
                ({"https_proxy": "http://p:1"},
                 {"host": "db.example", "hostaddr": "127.0.0.1",
                  "port": 4321})]:
            with mock.patch.dict(os.environ, env, clear=True), \
                    mock.patch.object(sync_state, "tunnel") as tunnel, \
                    mock.patch.object(dashboard, "connect_postgres") as pg:
                tunnel.return_value = contextlib.nullcontext(4321)
                pg.return_value = contextlib.nullcontext()
                with sync_state.connect(URL):
                    pass
            pg.assert_called_once_with(URL, **kwargs)


if __name__ == "__main__":
    unittest.main()
