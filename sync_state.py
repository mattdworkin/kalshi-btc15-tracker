#!/usr/bin/env python3
"""Copy the dashboard's state to Postgres, for the public copy to serve.

Reads the collector's database (never writes to it) and replaces one row in
Postgres. See "Public deployment" in README.md.

Usage:
    python3 sync_state.py [--db PATH] [--once | --interval SECONDS]

Environment: KALSHI_DATABASE_URL or DATABASE_URL, also read from data/sync.env.
"""

import argparse
import base64
import contextlib
import json
import logging
import os
import socket
import sys
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import unquote, urlsplit

import dashboard
import tracker

ENV_PATH = Path(__file__).parent / "data" / "sync.env"
INTERVAL_SECONDS = 900.0    # see README before shortening: Neon's free quota
RETRY_SECONDS = 30.0        # after an error; doubles up to the interval
TUNNEL_TIMEOUT = 30.0

CREATE = ("CREATE TABLE IF NOT EXISTS kalshi_dashboard_state ("
          "id INTEGER PRIMARY KEY CHECK (id=1), state JSONB NOT NULL,"
          " synced_at TIMESTAMPTZ NOT NULL)")
UPSERT = ("INSERT INTO kalshi_dashboard_state (id, state, synced_at)"
          " VALUES (1, %s::jsonb, %s) ON CONFLICT (id) DO UPDATE"
          " SET state = EXCLUDED.state, synced_at = EXCLUDED.synced_at")

log = logging.getLogger("sync")


class SyncError(Exception):
    """A problem whose message is safe to log."""

# --------------------------------------------------------------------------
# Configuration
# --------------------------------------------------------------------------

def load_env(path, environ):
    """Add a file's KEY=VALUE lines to environ; what's already set wins."""
    try:
        # utf-8-sig: a BOM (Windows editors add one) would otherwise glue
        # itself to the first key and silently ignore that setting.
        lines = Path(path).read_text(encoding="utf-8-sig").splitlines()
    except FileNotFoundError:
        return
    for line in lines:
        line = line.strip()
        # Shell-style "export KEY=VALUE" is how people often write these
        # files; without this the key is "export KEY" and the setting is
        # silently ignored.
        if line.startswith("export ") or line.startswith("export\t"):
            line = line[len("export"):].lstrip()
        key, eq, value = line.partition("=")
        if not eq or not key.strip() or key.startswith("#"):
            continue
        value = value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in "\"'":
            value = value[1:-1]
        environ.setdefault(key.strip(), value)


def database_url(environ):
    return environ.get("KALSHI_DATABASE_URL") or environ.get("DATABASE_URL")


def proxy_url(environ):
    # All four spellings: honouring https_proxy/HTTPS_PROXY/http_proxy
    # but not HTTP_PROXY meant an environment that only sets the last
    # silently connected directly instead of through the proxy.
    return (environ.get("https_proxy") or environ.get("HTTPS_PROXY")
            or environ.get("http_proxy") or environ.get("HTTP_PROXY"))

# --------------------------------------------------------------------------
# Postgres
# --------------------------------------------------------------------------

def pump(src, dst):
    """Copy until either end closes or goes quiet, then end both."""
    with contextlib.suppress(OSError):
        while data := src.recv(65536):
            dst.sendall(data)
    for s in (src, dst):
        with contextlib.suppress(OSError):
            s.shutdown(socket.SHUT_RDWR)


@contextlib.contextmanager
def tunnel(host, port, proxy):
    """A local port that leads to host:port through an HTTP proxy's CONNECT,
    for one connection."""
    p = urlsplit(proxy)
    request = f"CONNECT {host}:{port} HTTP/1.1\r\nHost: {host}:{port}\r\n"
    if p.username:
        login = f"{unquote(p.username)}:{unquote(p.password or '')}"
        request += ("Proxy-Authorization: Basic "
                    + base64.b64encode(login.encode()).decode() + "\r\n")
    with socket.create_connection((p.hostname, p.port or 3128),
                                  TUNNEL_TIMEOUT) as upstream, \
            socket.create_server(("127.0.0.1", 0)) as listener:
        upstream.sendall((request + "\r\n").encode())
        # A Postgres server never speaks first, so on success nothing follows
        # the reply's headers.
        reply = b""
        while b"\r\n\r\n" not in reply:
            data = upstream.recv(4096)
            if not data or len(reply) > 65536:
                raise SyncError("the proxy gave no answer to CONNECT")
            reply += data
        status = b"".join(reply.split(b"\r\n")[0].split()[1:2])
        if status != b"200":
            raise SyncError(f"the proxy refused CONNECT: {status!r}")
        listener.settimeout(TUNNEL_TIMEOUT)

        def relay():
            with contextlib.suppress(OSError):
                with listener.accept()[0] as client:
                    client.settimeout(TUNNEL_TIMEOUT)
                    back = threading.Thread(target=pump, daemon=True,
                                            args=(upstream, client))
                    back.start()
                    pump(client, upstream)
                    back.join()

        thread = threading.Thread(target=relay, daemon=True)
        thread.start()
        try:
            yield listener.getsockname()[1]
        finally:
            for s in (listener, upstream):  # wakes the threads
                with contextlib.suppress(OSError):
                    s.shutdown(socket.SHUT_RDWR)
            thread.join(5)


@contextlib.contextmanager
def connect(url):
    """A Postgres connection; commits if the block succeeds."""
    proxy = proxy_url(os.environ)
    if not proxy:
        with dashboard.connect_postgres(url) as db:
            yield db
        return
    u = urlsplit(url)
    if not u.hostname:
        raise SyncError("the database URL must look like postgresql://...")
    with tunnel(u.hostname, u.port or 5432, proxy) as port:
        # TCP goes to the tunnel; TLS still uses the real host name.
        with dashboard.connect_postgres(url, host=u.hostname,
                                        hostaddr="127.0.0.1",
                                        port=port) as db:
            yield db

# --------------------------------------------------------------------------
# Sync
# --------------------------------------------------------------------------

def sync(source, url, connect=connect):
    """Build the state from SQLite and replace the row with it."""
    state = source.load()
    if not state["ready"]:
        # Leave the last good copy there; it shows its age.
        raise SyncError(f"local database not ready: {state['reason']}")
    synced_at = datetime.fromtimestamp(state["server_now"], timezone.utc)
    state["synced_at"] = state["server_now"]
    body = json.dumps(state, separators=(",", ":"), allow_nan=False)
    with connect(url) as db:
        db.execute(CREATE)
        db.execute(UPSERT, (body, synced_at))
    c = state["collector"]
    age = c["heartbeat_age"]
    log.info("synced_at=%s snapshots=%d heartbeat_age=%s",
             synced_at.isoformat(timespec="seconds"), c["snapshots"],
             "none" if age is None else f"{age:.0f}s")


def try_sync(source, url, connect=connect):
    try:
        sync(source, url, connect)
        return True
    except SyncError as e:
        log.warning("sync failed: %s", e)
    except Exception as e:
        # Not the message, which can quote the URL.
        log.warning("sync failed: %s %s", type(e).__name__,
                    getattr(e, "sqlstate", None) or "")
    return False


def retry_delay(failures, interval):
    if not failures:
        return interval
    return min(RETRY_SECONDS * 2 ** min(failures - 1, 10),
               max(interval, RETRY_SECONDS))


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--db", default=str(tracker.DB_PATH),
                        help="the collector's SQLite database")
    parser.add_argument("--once", action="store_true", help="sync and exit")
    parser.add_argument("--interval", type=float, default=INTERVAL_SECONDS,
                        metavar="SECONDS", help="default: %(default)s")
    args = parser.parse_args(argv)
    if not 1 <= args.interval <= 86400:
        parser.error("--interval must be from 1 to 86400 seconds")
    logging.basicConfig(level=logging.INFO, stream=sys.stdout,
                        format="%(asctime)s %(levelname)s %(message)s")
    # Exit code 2: not configured.
    try:
        load_env(ENV_PATH, os.environ)
    except UnicodeDecodeError:
        # Not an OSError, so without this a sync.env saved as UTF-16 or
        # latin-1 crashes with a traceback instead of the clear exit 2.
        print(f"Can't read {ENV_PATH}: it isn't valid UTF-8; "
              "re-save it as UTF-8", file=sys.stderr)
        return 2
    except OSError as e:
        print(f"Can't read {ENV_PATH}: {e.strerror}", file=sys.stderr)
        return 2
    url = database_url(os.environ)
    if not url:
        print("No database: set KALSHI_DATABASE_URL or DATABASE_URL, in the "
              f"environment or in {ENV_PATH}", file=sys.stderr)
        return 2
    try:
        import psycopg  # noqa: F401
    except ImportError:
        print("psycopg isn't installed: pip install -r requirements.txt",
              file=sys.stderr)
        return 2

    source = dashboard.StateSource(args.db)
    if args.once:
        return 0 if try_sync(source, url) else 1
    failures = 0
    try:
        while True:
            failures = 0 if try_sync(source, url) else failures + 1
            time.sleep(retry_delay(failures, args.interval))
    except KeyboardInterrupt:
        return 0


if __name__ == "__main__":
    sys.exit(main())
