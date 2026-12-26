#!/usr/bin/env python3
"""Read-only web dashboard for the Kalshi BTC 15-minute tracker.

Serves one self-contained page and a JSON API from the database the collector
writes. Never writes to it, never calls Kalshi. Simulation only.

    /             the dashboard (dashboard.html)
    /api/state    everything the page shows
    /api/health   is the dashboard up, and is the collector writing?

Usage:
    python3 dashboard.py [--host 127.0.0.1] [--port 8765] [--db PATH]

Environment: DASHBOARD_HOST, DASHBOARD_PORT, DASHBOARD_DB.

With DATABASE_URL set it is the public copy instead: it serves the state that
sync_state.py last put in Postgres (needs psycopg), and says how old that is.
"""

import argparse
import contextlib
import gzip
import json
import logging
import math
import os
import socketserver
import sqlite3
import sys
import threading
import time
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler
from pathlib import Path
from zoneinfo import ZoneInfo

import tracker

PAGE_PATH = Path(__file__).parent / "dashboard.html"
EASTERN = ZoneInfo("America/New_York")
WEEK_DAYS = 7               # "last 7 days": today and the six ET days before
MAX_POINTS = 200            # per chart line
RECENT_INTERVALS = 12
RECENT_TRADES = 16
RECENT_GAPS = 5
DELAYED_SECONDS = 90.0      # heartbeats are normally 30s apart
STALE_PRICE_SECONDS = 45.0  # older prices aren't shown as current
CACHE_SECONDS = 1.0         # many open tabs cost no more than one
COVERAGE_SECONDS = 60.0     # coverage looks at every interval; it can wait
DB_TIMEOUT = 2.0
HOSTED_CACHE_SECONDS = 10.0
SYNC_OVERDUE_SECONDS = 1200.0  # syncs are 900s apart; allow one some retries
HOSTED_WAIT_SECONDS = 3.0   # Render gives a health check five seconds

log = logging.getLogger("dashboard")


def accepts_gzip(header):
    """True if Accept-Encoding allows gzip (a bare substring check would
    wrongly gzip for 'gzip;q=0' and miss an uppercase 'GZIP' token).
    A '*' entry allows any encoding not listed explicitly, so it allows
    gzip unless a 'gzip' entry says otherwise."""
    wildcard = False
    for part in header.split(","):
        token, _, params = part.strip().partition(";")
        token = token.strip().lower()
        if token not in ("gzip", "*"):
            continue
        allowed = True
        for param in params.split(";"):
            name, _, value = param.strip().partition("=")
            if name.strip().lower() == "q":
                try:
                    allowed = float(value) > 0
                except ValueError:
                    allowed = False
        if token == "gzip":
            return allowed  # an explicit entry beats any wildcard
        wildcard = allowed
    return wildcard

# --------------------------------------------------------------------------
# Database (read-only)
# --------------------------------------------------------------------------

def open_readonly(db_path):
    """Connect without being able to create, change or migrate anything."""
    uri = Path(os.path.abspath(db_path)).as_uri() + "?mode=ro"
    # autocommit, so the BEGIN in load_state() is ours alone
    db = sqlite3.connect(uri, uri=True, timeout=DB_TIMEOUT,
                         isolation_level=None)
    db.row_factory = sqlite3.Row
    return db


def not_ready(db_path, error, now):
    """What to tell the browser when the database can't be read."""
    text = str(error).lower()
    if not os.path.exists(db_path) or "no such table" in text \
            or "no such column" in text:
        reason = "no_data"
        message = ("The collector has not written yet. This page will fill in "
                   "by itself once it does.")
    elif "locked" in text or "busy" in text:
        reason = "locked"
        message = "The database is busy; retrying."
    else:
        reason = "unreadable"
        message = ("The database can't be read right now; retrying. Details "
                   "are in the dashboard's log.")
    return {"ready": False, "reason": reason, "message": message,
            "server_now": now.timestamp(), "simulation": True}

# --------------------------------------------------------------------------
# Live interval
# --------------------------------------------------------------------------

def window_phase(strategy, remaining, result=None):
    """Where the interval stands relative to a strategy's entry window."""
    if result:
        return "settled"
    if remaining <= 0:
        return "closed"  # result not posted yet
    if remaining > strategy["window_start"]:
        return "before"
    if remaining >= strategy["window_end"]:
        return "in"
    return "passed"


def entry_status(strategy, phase, trade, met, seen, best_ask, stake_pending):
    """One strategy's (state, explanation) for the current interval.

    met: is the threshold met now (None: no current price)?
    seen, best_ask: snapshots inside the window so far, and their highest ask.
    stake_pending: ride can't size an entry until its last trade resolves.
    """
    need = f"{100 * strategy['threshold']:.0f}%"
    if trade is not None:
        # A corrupt trade row (NULL side/price/contracts) must not 500
        # the whole state via .upper()/formatting: the entry happened,
        # only its display details are unavailable. Display only.
        price = _probability(trade["price"])
        side, contracts = trade["side"], trade["contracts"]
        if price is None or not isinstance(side, str) or not side \
                or type(contracts) is not int or contracts < 1:
            return "entered", "entered — trade details unavailable"
        return "entered", (f"{side.upper()} · {contracts} "
                           f"contracts @ {100 * price:.0f}%")
    if phase == "before":
        return "waiting", "waiting for the entry window"
    if phase == "in":
        if stake_pending:
            return "waiting", "waiting for its previous trade's result"
        if met is None:
            return "waiting", "in window, but no current price"
        if met:
            return "waiting", "threshold met — entry on the next snapshot"
        return "waiting", f"watching for a side to reach {need}"
    if not seen:
        return "sitting_out", "no entry — window was not recorded"
    if best_ask is not None and best_ask < strategy["threshold"]:
        return "sitting_out", (f"no entry — no side reached {need} "
                               f"(best {100 * best_ask:.0f}%)")
    return "sitting_out", "no entry this interval"


def downsample(rows, limit=MAX_POINTS):
    """At most `limit` evenly spaced rows, always keeping the ends."""
    if len(rows) <= limit:
        return list(rows)
    step = (len(rows) - 1) / (limit - 1)
    return [rows[round(i * step)] for i in range(limit)]


def _probability(value):
    """value as a float in [0, 1], else None (missing/corrupt quote)."""
    if isinstance(value, bool):
        return None
    try:
        value = float(value)
    except (TypeError, ValueError):
        return None
    return value if math.isfinite(value) and 0.0 <= value <= 1.0 else None


def implied_yes(snap):
    """Chance of YES the market implies: bid/ask midpoint, else last trade.

    A crossed book (bid > ask), an out-of-range or non-finite quote is
    corrupt data, not a price: fall back to the last trade, and to None
    (the page already renders that as "no two-sided price yet") rather
    than showing a midpoint outside [0, 1] or letting a non-finite value
    reach the strict-JSON encoder and 500 the whole state.
    """
    bid = _probability(snap["yes_bid"])
    ask = _probability(snap["yes_ask"])
    if bid is not None and ask is not None and bid <= ask \
            and ask - bid < 0.5:
        return (bid + ask) / 2
    return _probability(snap["last_price"])


def live_interval(db, now):
    row = db.execute(
        "SELECT * FROM intervals WHERE COALESCE(source, 'live') != 'backfill'"
        " ORDER BY close_time DESC LIMIT 1").fetchone()
    if row is None:
        return None
    ticker = row["ticker"]
    close = tracker.parse_ts(row["close_time"])
    remaining = (close - now).total_seconds()
    result = row["result"] or None

    snaps = db.execute(
        "SELECT ts, seconds_remaining, yes_bid, yes_ask, no_bid, no_ask,"
        " last_price, floor_strike FROM snapshots WHERE ticker=?"
        " ORDER BY id", (ticker,)).fetchall()  # one interval: ~200 rows
    snap = snaps[-1] if snaps else None
    fresh = snap is not None and remaining > 0 and (
        now - tracker.parse_ts(snap["ts"])
    ).total_seconds() <= STALE_PRICE_SECONDS

    trades = {t["strategy"]: t for t in db.execute(
        "SELECT * FROM trades WHERE ticker=?", (ticker,))}
    strategies = []
    for strat in tracker.STRATEGIES:
        phase = window_phase(strat, remaining, result)
        met = None
        if phase == "in" and fresh:
            met = tracker.entry_signal(strat, remaining, snap["yes_ask"],
                                       snap["no_ask"]) is not None
        in_window = [s for s in snaps if strat["window_end"]
                     <= s["seconds_remaining"] <= strat["window_start"]]
        asks = [p for s in in_window for p in (s["yes_ask"], s["no_ask"])
                if p is not None and 0 < p < 1]
        trade = trades.get(strat["name"])
        pending = (strat["sizing"] == "ride" and trade is None
                   and tracker.ride_stake(db, strat["name"], now) is None)
        state, text = entry_status(strat, phase, trade, met, len(in_window),
                                   max(asks, default=None), pending)
        strategies.append({
            "name": strat["name"], "phase": phase, "threshold_met": met,
            "threshold": strat["threshold"],
            "window_start": strat["window_start"],
            "window_end": strat["window_end"],
            "state": state, "text": text,
            "trade": trade_json(trade) if trade is not None else None})

    strike = row["floor_strike"]
    if strike is None and snap is not None:
        strike = snap["floor_strike"]
    prices = None
    if snap is not None:
        prices = {k: snap[k] for k in ("yes_bid", "yes_ask", "no_bid",
                                       "no_ask", "last_price")}
        prices["implied_yes"] = implied_yes(snap)
        prices["ts"] = tracker.parse_ts(snap["ts"]).timestamp()
        prices["fresh"] = fresh
    return {
        "ticker": ticker, "close": close.timestamp(), "remaining": remaining,
        "duration": tracker.INTERVAL_SECONDS, "strike": strike,
        "result": result, "final": row["expiration_value"], "prices": prices,
        "strategies": strategies,
        # [seconds since the open, yes ask, no ask]
        "path": [[round(tracker.INTERVAL_SECONDS - s["seconds_remaining"], 1),
                  s["yes_ask"], s["no_ask"]] for s in downsample(snaps)]}


def trade_json(t):
    return {
        "strategy": t["strategy"], "ticker": t["ticker"], "side": t["side"],
        "entered": tracker.parse_ts(t["entry_ts"]).timestamp(),
        "seconds_remaining": t["seconds_remaining"],
        "price": t["price"], "contracts": t["contracts"],
        "stake": t["stake"], "cost": t["cost"], "fee": t["fee"],
        "settled": bool(t["settled"]),
        "won": bool(t["won"]) if t["settled"] else None,
        "pnl": t["pnl"] if t["settled"] else None}

# --------------------------------------------------------------------------
# Strategy results
# --------------------------------------------------------------------------

def period_starts(now):
    """Unix seconds when each period began, at midnight US Eastern."""
    today = now.astimezone(EASTERN).replace(
        hour=0, minute=0, second=0, microsecond=0)
    # Wall-clock subtraction: still midnight ET across a DST change.
    week = today - timedelta(days=WEEK_DAYS - 1)
    return {"today": int(today.timestamp()), "week": int(week.timestamp()),
            "all": 0}


# A trade belongs to the moment its interval closed, as in tracker.py.
CLOSED = ("CAST(strftime('%s', COALESCE(i.close_time, t.entry_ts))"
          " AS INTEGER)")
SETTLED = (" FROM trades t LEFT JOIN intervals i ON i.ticker = t.ticker"
           " WHERE t.strategy = ? AND t.settled = 1")


def period_stats(db, name, since):
    r = db.execute(
        "SELECT COUNT(*) n, COALESCE(SUM(t.won), 0) wins,"
        " COALESCE(SUM(t.pnl), 0) pnl, COALESCE(SUM(t.cost + t.fee), 0) staked,"
        " AVG((t.cost + t.fee) / t.contracts) breakeven,"
        f" MIN(t.entry_ts) first_entry{SETTLED} AND {CLOSED} >= ?",
        (name, since)).fetchone()
    s = dict(r)
    s["rate"] = r["wins"] / r["n"] if r["n"] else None
    s["roi"] = r["pnl"] / r["staked"] if r["staked"] else None
    return s


def history_curve(db, name, limit=MAX_POINTS):
    """[closed, cumulative P&L, cumulative win rate, trade no.] per trade,
    thinned to about `limit` trades and always including the latest."""
    rows = db.execute(
        "WITH c AS (SELECT closed, ROW_NUMBER() OVER w n, SUM(pnl) OVER w pnl,"
        " SUM(won) OVER w wins, COUNT(*) OVER () total FROM"
        f" (SELECT t.id id, t.pnl pnl, t.won won, {CLOSED} closed{SETTLED})"
        " WINDOW w AS (ORDER BY closed, id ROWS UNBOUNDED PRECEDING))"
        " SELECT * FROM c"
        # Integer ceil(total / limit): every step-th trade, counting back
        # from the latest.
        " WHERE (total - n) % ((total + ? - 1) / ?) = 0 ORDER BY n",
        (name, limit, limit)).fetchall()
    return [[r["closed"], round(r["pnl"], 2), round(r["wins"] / r["n"], 4),
             r["n"]] for r in rows]


def strategy_history(db, now):
    """The slow-changing part: only a settlement or a new day changes it."""
    starts = period_starts(now)
    out = {}
    for strat in tracker.STRATEGIES:
        name = strat["name"]
        periods = {k: period_stats(db, name, v) for k, v in starts.items()}
        total = periods["all"]
        ci = (tracker.wilson_interval(total["wins"], total["n"])
              if total["n"] else None)
        out[name] = {"periods": periods, "ci": ci,
                     "verdict": tracker.verdict(name, total, now),
                     "curve": history_curve(db, name)}
    return out


def strategy_cards(db, now, history):
    cards = []
    for strat in tracker.STRATEGIES:
        name = strat["name"]
        opens = db.execute(
            "SELECT * FROM trades WHERE strategy=? AND settled=0"
            " ORDER BY entry_ts DESC", (name,)).fetchall()
        card = {"name": name, "sizing": strat["sizing"],
                "unit": tracker.UNIT_SIZE, "open_count": len(opens),
                "open": trade_json(opens[0]) if opens else None,
                **history[name]}
        if strat["sizing"] == "ride":
            sizing = tracker.ride_stake(db, name, now)
            card["next_stake"] = None if sizing is None else sizing[0]
            card["streak"] = None if sizing is None else sizing[1]
            card["max_wins"] = tracker.RIDE_MAX_WINS
        cards.append(card)
    return cards

# --------------------------------------------------------------------------
# Tables and collector health
# --------------------------------------------------------------------------

def recent_intervals(db):
    return [{
        "ticker": r["ticker"], "close": tracker.epoch(r["close_time"]),
        "strike": r["floor_strike"], "final": r["expiration_value"],
        "result": r["result"] or None, "source": r["source"] or "live",
    } for r in db.execute("SELECT * FROM intervals ORDER BY close_time DESC"
                          " LIMIT ?", (RECENT_INTERVALS,))]


def recent_trades(db):
    return [trade_json(t) for t in db.execute(
        "SELECT * FROM trades ORDER BY id DESC LIMIT ?", (RECENT_TRADES,))]


def coverage(db, now):
    """tracker.coverage(), done in SQL without scanning every snapshot."""
    end = tracker.iso(now.timestamp())
    live = ("FROM intervals i WHERE COALESCE(i.source, 'live') != 'backfill'"
            " AND i.close_time <= ?")
    r = db.execute("SELECT MIN(i.close_time) first,"
                   f" COUNT(DISTINCT i.close_time) n {live}", (end,)).fetchone()
    if r["first"] is None:
        return None
    expected = int(now.timestamp() - tracker.epoch(r["first"])
                   ) // tracker.INTERVAL_SECONDS + 1
    filled = db.execute(
        "SELECT COUNT(DISTINCT b.close_time) n FROM intervals b"
        " WHERE b.source = 'backfill' AND b.close_time BETWEEN ? AND ?"
        f" AND b.close_time NOT IN (SELECT i.close_time {live})",
        (r["first"], end, end)).fetchone()["n"]
    watched = db.execute(
        f"SELECT COUNT(*) n {live} AND EXISTS (SELECT 1 FROM snapshots s"
        " WHERE s.ticker = i.ticker AND s.seconds_remaining BETWEEN ? AND ?)",
        (end, min(s["window_end"] for s in tracker.STRATEGIES),
         max(s["window_start"] for s in tracker.STRATEGIES))).fetchone()["n"]
    return {"first": tracker.epoch(r["first"]), "expected": expected,
            "live": r["n"], "backfilled": filled, "watched": watched,
            "missed": max(0, expected - r["n"] - filled)}


def heartbeat_status(age):
    if age is None:
        return "none"
    if age <= DELAYED_SECONDS:
        return "alive"
    return "delayed" if age <= tracker.ALIVE_SECONDS else "down"


def make_alert(status, heartbeat, hosted=None):
    """The banner for the top of the page, or None if all is well.

    status: the collector's, as of the last sync if `hosted`.
    since: when the data stopped (unix seconds); the page shows its age.
    stale: True only for the overdue-sync alert, so the page need not
    recognise it by parsing the title text.
    """
    overdue = hosted and hosted["sync_age_seconds"] > SYNC_OVERDUE_SECONDS
    if overdue and status != "disabled":
        since = hosted["synced_at"]
        detail = ("This page should update every 15 minutes, but the sync has "
                  "stopped. The collector may be down too.")
        if status == "down":
            since = heartbeat
            detail = ("The collector was down at the last sync, and the sync "
                      "has stopped too.")
        return {"level": "bad", "title": "STALE DATA — not updating",
                "since": since, "detail": detail, "stale": True}
    if status == "down":
        return {"level": "bad", "title": "COLLECTOR DOWN — not recording",
                "since": heartbeat,
                "detail": "Intervals are being missed. Everything below is "
                          "the last recorded data.", "stale": False}
    if status == "delayed":
        return {"level": "warn", "title": "Collector delayed",
                "since": heartbeat,
                "detail": "Kalshi may be refusing requests, or the collector "
                          "may be restarting.", "stale": False}
    if status == "disabled":
        return {"level": "warn", "title": "Collection is turned off",
                "since": heartbeat,
                "detail": "data/collector.disabled is present. Showing "
                          "recorded history.", "stale": False}
    if status == "none":
        return {"level": "warn", "title": "Nothing collected yet",
                "since": None,
                "detail": "The collector has not written a heartbeat.",
                "stale": False}
    return None


def collector_status(db, now, disabled):
    meta = tracker.get_meta(db)

    def stamp(key):
        return (tracker.parse_ts(meta[key]).timestamp()
                if meta.get(key) else None)

    beat = stamp("last_poll_ts")
    age = None if beat is None else now.timestamp() - beat
    status = heartbeat_status(age)
    if disabled and status != "alive":
        status = "disabled"
    gaps = db.execute("SELECT COUNT(*) n FROM gaps").fetchone()["n"]
    return {
        "status": status, "heartbeat": beat, "heartbeat_age": age,
        "started": stamp("collector_started_ts"),
        "last_snapshot": stamp("last_snapshot_ts"),
        "version": meta.get("version"), "gap_count": gaps,
        # Ids only ever grow and nothing is deleted, so this is the count.
        "snapshots": db.execute(
            "SELECT COALESCE(MAX(id), 0) n FROM snapshots").fetchone()["n"],
        "gaps": [{"start": tracker.epoch(g["gap_start"]),
                  "end": tracker.epoch(g["gap_end"]),
                  "missed": g["intervals_missed"],
                  "backfilled": g["backfilled"], "done": bool(g["done"])}
                 for g in db.execute("SELECT * FROM gaps ORDER BY id DESC"
                                     " LIMIT ?", (RECENT_GAPS,))]}

# --------------------------------------------------------------------------
# State
# --------------------------------------------------------------------------

def build_state(db, now, cache=None, disabled=False):
    """Everything the page shows. cache: a dict kept between calls."""
    cache = {} if cache is None else cache

    counts = db.execute("SELECT COUNT(*) n, COALESCE(SUM(settled), 0) s"
                        " FROM trades").fetchone()
    key = (counts["n"], counts["s"], period_starts(now)["today"])
    if cache.get("history_key") != key:
        cache["history"] = strategy_history(db, now)
        cache["history_key"] = key

    quarter = now.timestamp() // COVERAGE_SECONDS
    if cache.get("coverage_key") != quarter:
        cache["coverage"] = coverage(db, now)
        cache["coverage_key"] = quarter

    collector = collector_status(db, now, disabled)
    return {
        "ready": True, "simulation": True, "server_now": now.timestamp(),
        "alert": make_alert(collector["status"], collector["heartbeat"]),
        "timezone": "America/New_York", "week_days": WEEK_DAYS,
        "live": live_interval(db, now),
        "strategies": strategy_cards(db, now, cache["history"]),
        "intervals": recent_intervals(db),
        "trades": recent_trades(db),
        "collector": collector,
        "coverage": cache["coverage"]}


class StateSource:
    """Loads the state for every request thread, at most once a second."""

    def __init__(self, db_path):
        self.db_path = str(db_path)
        self.marker = os.path.join(
            os.path.dirname(os.path.abspath(self.db_path)),
            "collector.disabled")
        self.lock = threading.Lock()
        self.cache = {}
        self.state = None
        self.loaded = None
        self.last_error = None

    def load(self):
        now = datetime.now(timezone.utc)
        try:
            # A short-lived connection notices a replaced database and never
            # holds up the collector's WAL checkpoints.
            with contextlib.closing(open_readonly(self.db_path)) as db:
                db.execute("BEGIN")  # one consistent view across queries
                state = build_state(db, now, self.cache,
                                    os.path.exists(self.marker))
            self.last_error = None
            return state
        except sqlite3.Error as e:
            self.cache.clear()
            if str(e) != self.last_error:  # not every two seconds
                log.warning("can't read %s: %s", self.db_path, e)
                self.last_error = str(e)
            return not_ready(self.db_path, e, now)

    def get(self):
        with self.lock:
            tick = time.monotonic()
            if self.loaded is None or tick - self.loaded >= CACHE_SECONDS:
                self.state = self.load()
                self.loaded = time.monotonic()
            # The page sets its clock by this.
            return {**self.state, "server_now": time.time()}

# --------------------------------------------------------------------------
# Public copy (Postgres)
# --------------------------------------------------------------------------

def eastern_day(seconds):
    return datetime.fromtimestamp(seconds, EASTERN).date()


def hosted_state(stored, synced_at, now):
    """A synced state as of `now` (unix seconds): whatever depends on the
    clock is worked out again, so that old data never looks current."""
    c = dict(stored["collector"])
    at_sync = c["status"]
    hosted = {
        "synced_at": synced_at, "sync_age_seconds": max(0.0, now - synced_at),
        # Between syncs any heartbeat looks old, so this is what tells a
        # collector that is down from one we just haven't heard from.
        "collector_at_sync": at_sync,
        # Since the sync a new ET day began: its "today" is another day.
        "new_day": (eastern_day(now) != eastern_day(synced_at))}
    state = {**stored, "server_now": now, "hosted": hosted,
             "collector": c,
             "alert": make_alert(at_sync, c["heartbeat"], hosted)}
    if c["heartbeat"] is not None:
        c["heartbeat_age"] = now - c["heartbeat"]
        if c["status"] not in ("disabled", "none"):
            c["status"] = heartbeat_status(c["heartbeat_age"])

    if stored["live"] is None:
        return state
    live = state["live"] = dict(stored["live"])
    live["remaining"] = live["close"] - now
    fresh = False
    if live["prices"] is not None:
        fresh = (live["remaining"] > 0
                 and now - live["prices"]["ts"] <= STALE_PRICE_SECONDS)
        live["prices"] = {**live["prices"], "fresh": fresh}
    live["strategies"] = []
    for old in stored["live"]["strategies"]:
        phase = window_phase(old, live["remaining"], live["result"])
        met = old["threshold_met"] if phase == "in" and fresh else None
        s = {**old, "phase": phase, "threshold_met": met}
        if s["state"] == "waiting" and (phase, met) != (
                old["phase"], old["threshold_met"]):
            s["text"] = "not known until the next sync"
        live["strategies"].append(s)
    return state


def connect_postgres(url, **kwargs):
    import psycopg  # only the public copy and its sync need it
    return psycopg.connect(url, connect_timeout=10, keepalives_idle=10,
                           keepalives_interval=5, keepalives_count=2, **kwargs)


class HostedSource:
    """StateSource for the public copy. Loads in the background, so that a
    slow Postgres can't hold up health checks."""

    def __init__(self, url, connect=connect_postgres):
        self.url = url
        self.connect = connect
        self.lock = threading.Lock()
        self.row = None     # (state, synced_at), if the last load found one
        self.reason = "unreachable"
        self.loaded = None
        self.loader = None  # the thread, while loading

    def load(self):
        row = None
        try:
            with self.connect(self.url) as db:
                if db.execute("SELECT to_regclass('kalshi_dashboard_state')"
                              ).fetchone()[0] is not None:
                    row = db.execute("SELECT state, synced_at FROM"
                                     " kalshi_dashboard_state WHERE id = 1"
                                     ).fetchone()
            reason = "no_data"
        except Exception as e:
            # Not the message, which can quote the URL.
            log.warning("can't read Postgres: %s", type(e).__name__)
            row, reason = None, "unreachable"
        with self.lock:
            self.row, self.reason = row, reason
            self.loaded = time.monotonic()
            self.loader = None

    def get(self):
        with self.lock:
            if self.loader is None and (
                    self.loaded is None or time.monotonic() - self.loaded
                    >= HOSTED_CACHE_SECONDS):
                self.loader = threading.Thread(target=self.load, daemon=True)
                self.loader.start()
            loader = self.loader
        if loader is not None:
            loader.join(HOSTED_WAIT_SECONDS)
        with self.lock:
            row, reason = self.row, self.reason
            if loader is not None and self.loader is loader and row is None:
                # Still waiting. (A row we have is served: it shows its age.)
                reason = "unreachable"
        now = time.time()
        if row is not None:
            return hosted_state(row[0], row[1].timestamp(), now)
        message = ("Nothing has been synced to this public copy yet."
                   if reason == "no_data" else
                   "The public copy's database can't be reached right now; "
                   "retrying.")
        return {"ready": False, "reason": reason, "message": message,
                "server_now": now, "simulation": True}


def health(state):
    out = {"ok": True, "simulation": True, "database": state["ready"],
           "server_now": state["server_now"]}
    if state["ready"]:
        out["collector"] = state["collector"]["status"]
        out["heartbeat_age"] = state["collector"]["heartbeat_age"]
        if "hosted" in state:
            out["sync_age_seconds"] = state["hosted"]["sync_age_seconds"]
            out["collector_at_sync"] = state["hosted"]["collector_at_sync"]
    else:
        out["collector"] = "unknown"
        out["reason"] = state["reason"]
    return out

# --------------------------------------------------------------------------
# HTTP
# --------------------------------------------------------------------------

class Handler(BaseHTTPRequestHandler):
    server_version = "kalshi-btc15-dashboard"
    sys_version = ""
    timeout = 15  # don't let an idle connection keep a thread

    def do_GET(self):
        try:
            status, kind, body = self.respond()
        except Exception:
            log.exception("error serving %s", self.path)
            status, kind, body = as_json({"error": "internal error"}, 500)
        try:
            self.send_body(status, kind, body)
        except OSError:
            pass  # the browser went away

    do_HEAD = do_GET

    def method_not_allowed(self):
        # Read-only dashboard: answer writes with the same JSON + security
        # headers as everything else, not BaseHTTPRequestHandler's default
        # 501 HTML page (which also advertises the server version).
        status, kind, body = as_json({"error": "method not allowed"}, 405)
        try:
            self.send_body(status, kind, body,
                           extra_headers=(("Allow", "GET, HEAD"),))
        except OSError:
            pass  # the browser went away

    do_POST = do_PUT = do_PATCH = do_DELETE = do_OPTIONS = method_not_allowed

    def __getattr__(self, name):
        # Any other method (TRACE, CONNECT, ...) gets the same 405, not
        # BaseHTTPRequestHandler's default 501 HTML page. It dispatches by
        # looking up do_<METHOD>, which lands here when that isn't defined.
        if name.startswith("do_"):
            return self.method_not_allowed
        raise AttributeError(name)

    def respond(self):
        path = self.path.split("?", 1)[0]
        if path in ("/", "/index.html"):
            return 200, "text/html; charset=utf-8", PAGE_PATH.read_bytes()
        if path == "/api/state":
            return as_json(self.server.source.get())
        if path == "/api/health":
            return as_json(health(self.server.source.get()))
        return as_json({"error": "not found"}, 404)

    def send_body(self, status, kind, body, extra_headers=()):
        zipped = accepts_gzip(self.headers.get("Accept-Encoding", ""))
        if zipped:
            body = gzip.compress(body, 5)
        self.send_response(status)
        self.send_header("Content-Type", kind)
        self.send_header("Content-Length", str(len(body)))
        if zipped:
            self.send_header("Content-Encoding", "gzip")
        self.send_header("Vary", "Accept-Encoding")
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Referrer-Policy", "no-referrer")
        for name, value in extra_headers:
            self.send_header(name, value)
        self.send_header(
            "Content-Security-Policy",
            "default-src 'none'; script-src 'unsafe-inline'; style-src"
            " 'unsafe-inline'; connect-src 'self'; img-src data:;"
            " base-uri 'none'; form-action 'none'; frame-ancestors 'none'")
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    def log_message(self, *args):
        pass  # a line per poll would be noise


def as_json(data, status=200):
    # allow_nan=False: Python's default emits bare NaN/Infinity tokens,
    # which are not JSON and make the page's JSON.parse throw. A
    # non-finite value in state is a bug; fail loudly here (the handler
    # turns it into a 500 JSON error) instead of serving a body no
    # client can parse. sync_state already dumps the same state strict.
    body = json.dumps(data, separators=(",", ":"), allow_nan=False).encode()
    return status, "application/json; charset=utf-8", body


# Not http.server.ThreadingHTTPServer: it looks its own name up in DNS as it
# starts, which can hang.
class Server(socketserver.ThreadingMixIn, socketserver.TCPServer):
    allow_reuse_address = True
    daemon_threads = True
    request_queue_size = 32

    def __init__(self, address, source):
        self.source = source
        super().__init__(address, Handler)

    def handle_error(self, request, client_address):
        error = sys.exc_info()[1]
        if not isinstance(error, OSError):  # dropped connections are routine
            log.error("request failed", exc_info=True)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    env = os.environ.get
    parser.add_argument("--host", default=env("DASHBOARD_HOST", "127.0.0.1"))
    # argparse converts string defaults too, so a bad value is a clean error.
    parser.add_argument("--port", type=int, default=env("DASHBOARD_PORT",
                                                        "8765"))
    parser.add_argument("--db", default=env("DASHBOARD_DB",
                                            str(tracker.DB_PATH)),
                        help="the collector's SQLite database")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, stream=sys.stdout,
                        format="%(levelname)s %(message)s")
    url = env("DATABASE_URL")
    if url:
        try:
            import psycopg  # noqa: F401
        except ImportError:
            print("DATABASE_URL is set, but psycopg isn't installed: "
                  "pip install -r requirements.txt", file=sys.stderr)
            return 1
    source = HostedSource(url) if url else StateSource(args.db)
    try:
        server = Server((args.host, args.port), source)
    except (OSError, OverflowError) as e:
        print(f"Can't listen on {args.host}:{args.port}: {e}", file=sys.stderr)
        return 1
    with server:
        log.info("dashboard on http://%s:%d/ reading %s (simulation only)",
                 args.host, args.port, "Postgres" if url else args.db)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass
    return 0


if __name__ == "__main__":
    sys.exit(main())
