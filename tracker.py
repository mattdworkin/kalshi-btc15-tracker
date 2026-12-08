#!/usr/bin/env python3
"""Kalshi BTC 15-minute interval tracker + paper-strategy experiment.

Records every KXBTC15M interval in real time from Kalshi's public API
(no auth, no account, no orders — simulation only) and runs a few
configurable entry strategies against the observed prices at a fixed
$100 simulated unit size, settling each interval when Kalshi resolves it.

Usage:
    python3 tracker.py run       # record intervals + paper-trade forever
    python3 tracker.py status    # live interval + strategy standings
    python3 tracker.py report    # standings + recent intervals/trades
    python3 tracker.py profit    # coverage + is it profitable? (--csv, --daily)
    python3 tracker.py summary   # compact last-24h digest
"""

import argparse
import email.utils
import http.client
import json
import logging
import logging.handlers
import math
import random
import signal
import sqlite3
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path

# --------------------------------------------------------------------------
# Config — everything tunable lives here.
# --------------------------------------------------------------------------

API_BASE = "https://external-api.kalshi.com/trade-api/v2"
SERIES_TICKER = "KXBTC15M"
DB_PATH = Path(__file__).parent / "data" / "tracker.db"
POLL_SECONDS = 5.0          # snapshot cadence (2s polling drew HTTP 429s)
API_TIMEOUT = 10.0          # a third of the entry window
RETRY_SECONDS = 5.0         # after a failed poll; doubles each time...
RETRY_429_SECONDS = 10.0    # ...starting here if Kalshi says to slow down...
RETRY_MAX_SECONDS = 60.0    # ...up to this
RETRY_WINDOW_SECONDS = 5.0  # longest wait inside the 30s entry window
RETRY_AFTER_MAX = 300.0     # don't let a bad Retry-After stop collection
SETTLE_SECONDS = 30.0       # how often to check just-closed intervals
OLD_SETTLE_SECONDS = 900.0  # how often to also check STALE_SECONDS-old ones
STALE_SECONDS = 3600.0      # closed this long without a result: stop waiting
UNIT_SIZE = 100.0           # simulated dollars per entry
FEE_RATE = 0.07             # Kalshi quadratic taker fee: ceil(0.07*C*P*(1-P))

VERSION = "2.0"
INTERVAL_SECONDS = 900      # intervals close on UTC quarter hours
BUSY_TIMEOUT_MS = 5000      # wait this long for another process's DB lock
HEARTBEAT_SECONDS = 30.0    # at most one heartbeat write per this long
ALIVE_SECONDS = 300.0       # heartbeat older than this: collector looks dead
BACKFILL_SECONDS = 60.0     # one request per pass, at most this often
BACKFILL_MAX_DELAY = 960.0  # ...slowing to this while requests fail
BACKFILL_RETRY_SECONDS = 900.0     # rescan a gap whose results aren't posted
BACKFILL_RECENT_SECONDS = 120.0    # ...or this, for half an hour after the gap
BACKFILL_GIVE_UP_SECONDS = 86400.0  # stop rescanning this long after the gap
BACKFILL_PAGE = 200         # markets per request
LOG_BYTES = 5_000_000       # --log-file rotation: 5 MB x 3 old files
LOG_BACKUPS = 3
MIN_CONCLUSIVE_TRADES = 100  # never call a strategy on fewer trades than this

# Each strategy: during [window_end, window_start] seconds remaining in the
# interval, the first time one side's ask price is >= threshold, enter that
# side once (simulated fill at the ask) and hold to settlement.
#   flat: UNIT_SIZE dollars every interval.
#   ride: start at UNIT_SIZE; on a win roll the full payout into the next
#         interval; after RIDE_MAX_WINS consecutive wins take profit and
#         reset to UNIT_SIZE. A loss resets to UNIT_SIZE.
# Matthew's example: $100 -> win ~$150 -> enter $150 -> win ~$300 -> reset.
RIDE_MAX_WINS = 2
STRATEGIES = [
    {"name": "flat", "sizing": "flat",
     "window_start": 13 * 60, "window_end": 12 * 60 + 30, "threshold": 0.60},
    {"name": "ride", "sizing": "ride",
     "window_start": 13 * 60, "window_end": 12 * 60 + 30, "threshold": 0.60},
]

log = logging.getLogger("tracker")
log.addHandler(logging.NullHandler())  # silent until setup_logging()


def setup_logging(log_file=None):
    """UTC-timestamped lines to stdout, plus a size-bounded log_file."""
    handlers = [logging.StreamHandler(sys.stdout)]
    problem = None
    if log_file:
        try:
            Path(log_file).parent.mkdir(parents=True, exist_ok=True)
            handlers.append(logging.handlers.RotatingFileHandler(
                log_file, maxBytes=LOG_BYTES, backupCount=LOG_BACKUPS,
                encoding="utf-8"))
        except OSError as e:
            problem = e
    fmt = logging.Formatter("%(asctime)sZ %(levelname)s %(message)s",
                            "%Y-%m-%dT%H:%M:%S")
    fmt.converter = time.gmtime
    for handler in log.handlers:
        handler.close()
    log.handlers.clear()
    for handler in handlers:
        handler.setFormatter(fmt)
        log.addHandler(handler)
    log.setLevel(logging.INFO)
    log.propagate = False
    if problem:  # collecting matters more than the log file
        log.warning("can't write %s (%s); logging to stdout only",
                    log_file, problem)

# --------------------------------------------------------------------------
# Kalshi public API (no auth for market data)
# --------------------------------------------------------------------------

class RateLimited(OSError):
    """Not sent: an earlier response's Retry-After hasn't run out."""

    def __init__(self, wait):
        super().__init__(f"waiting {wait:.0f}s as Kalshi's Retry-After asked")
        self.retry_after = wait


hold_until = 0.0  # time.monotonic() before which nothing is sent


def parse_retry_after(value):
    """Seconds to wait, from a Retry-After header (seconds or a date)."""
    value = (value or "").strip()
    if value.isdecimal():
        seconds = float(value)
    else:
        try:
            when = email.utils.parsedate_to_datetime(value)
        except (TypeError, ValueError):
            return None
        if when.tzinfo is None:
            when = when.replace(tzinfo=timezone.utc)
        seconds = (when - datetime.now(timezone.utc)).total_seconds()
    return min(max(seconds, 0.0), RETRY_AFTER_MAX)


def api_get(path):
    global hold_until
    wait = hold_until - time.monotonic()
    if wait > 0:
        raise RateLimited(wait)
    req = urllib.request.Request(
        API_BASE + path, headers={"User-Agent": "kalshi-btc15-tracker/1.0"})
    try:
        with urllib.request.urlopen(req, timeout=API_TIMEOUT) as resp:
            return json.loads(resp.read().decode())
    except urllib.error.HTTPError as e:
        e.retry_after = parse_retry_after(e.headers.get("Retry-After"))
        if e.retry_after:  # polls, settlement and backfill all wait
            hold_until = time.monotonic() + e.retry_after
        e.close()
        raise


def retry_delay(failures, error, now):
    """Seconds to wait after the latest of `failures` polls in a row failed.

    Exponential with jitter, but never sleeps through an entry window unless
    Kalshi's Retry-After says to.
    """
    limited = isinstance(error, urllib.error.HTTPError) and error.code == 429
    base = RETRY_429_SECONDS if limited else RETRY_SECONDS
    delay = min(base * 2 ** min(failures - 1, 10), RETRY_MAX_SECONDS)
    delay *= random.uniform(0.75, 1.25)
    elapsed = now.timestamp() % INTERVAL_SECONDS
    opens = INTERVAL_SECONDS - max(s["window_start"] for s in STRATEGIES)
    closes = INTERVAL_SECONDS - min(s["window_end"] for s in STRATEGIES)
    if opens <= elapsed <= closes:
        delay = min(delay, RETRY_WINDOW_SECONDS * random.uniform(0.75, 1))
    elif elapsed < opens < elapsed + delay:
        delay = opens - elapsed + random.uniform(0, 2)
    asked = getattr(error, "retry_after", None)
    if asked:
        delay = max(delay, asked + random.uniform(0, 1))
    return delay


def fetch_open_market():
    """The currently-open BTC 15-min market (nearest close), or None."""
    data = api_get(f"/markets?series_ticker={SERIES_TICKER}&status=open&limit=10")
    now = datetime.now(timezone.utc)
    candidates = [m for m in data.get("markets", [])
                  if parse_ts(m["close_time"]) > now]
    if not candidates:
        return None
    return min(candidates, key=lambda m: m["close_time"])


def fetch_market(ticker):
    return api_get(f"/markets/{ticker}")["market"]


def fetch_settled_page(start, end, cursor=""):
    """One page of settled markets closing in [start, end] (unix seconds).

    Kalshi may refuse status=settled combined with close-time filters (HTTP
    400). If so ask again without it; settled_rows() checks results anyway.
    """
    query = {"series_ticker": SERIES_TICKER, "min_close_ts": start,
             "max_close_ts": end, "limit": BACKFILL_PAGE}
    if cursor:
        query["cursor"] = cursor
    try:
        return api_get("/markets?" + urllib.parse.urlencode(
            {**query, "status": "settled"}))
    except urllib.error.HTTPError as e:
        if e.code != 400:
            raise
        e.close()
    return api_get("/markets?" + urllib.parse.urlencode(query))


def parse_ts(s):
    return datetime.fromisoformat(s.replace("Z", "+00:00"))


def epoch(s):
    return int(parse_ts(s).timestamp())


def iso(seconds):
    return datetime.fromtimestamp(
        seconds, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def fnum(market, field):
    v = market.get(field)
    try:
        return float(v) if v not in (None, "") else None
    except (TypeError, ValueError):
        return None

# --------------------------------------------------------------------------
# Storage
# --------------------------------------------------------------------------

SCHEMA = """
CREATE TABLE IF NOT EXISTS intervals (
    ticker TEXT PRIMARY KEY,
    open_time TEXT, close_time TEXT,
    floor_strike REAL, expiration_value REAL,
    result TEXT, settled INTEGER DEFAULT 0,
    source TEXT DEFAULT 'live'  -- 'backfill': result only, never watched
);
CREATE TABLE IF NOT EXISTS snapshots (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ticker TEXT, ts TEXT, seconds_remaining REAL,
    yes_bid REAL, yes_ask REAL, no_bid REAL, no_ask REAL,
    last_price REAL, floor_strike REAL,
    volume REAL, open_interest REAL
);
CREATE INDEX IF NOT EXISTS idx_snap_ticker ON snapshots(ticker);
CREATE TABLE IF NOT EXISTS trades (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    strategy TEXT, ticker TEXT, side TEXT,
    entry_ts TEXT, seconds_remaining REAL,
    stake REAL, ride_streak INTEGER DEFAULT 0,
    price REAL, contracts INTEGER, cost REAL, fee REAL,
    settled INTEGER DEFAULT 0, won INTEGER, payout REAL, pnl REAL,
    UNIQUE(strategy, ticker)
);
CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT);
-- Runs of intervals nobody was watching: closes in (gap_start, gap_end].
CREATE TABLE IF NOT EXISTS gaps (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    gap_start TEXT, gap_end TEXT, detected_ts TEXT,
    intervals_missed INTEGER, backfilled INTEGER DEFAULT 0,
    done INTEGER DEFAULT 0,          -- nothing left to backfill, or gave up
    next_try REAL DEFAULT 0,         -- unix seconds
    cursor TEXT DEFAULT '', pages INTEGER DEFAULT 0,  -- scan in progress
    UNIQUE(gap_start, gap_end)
);
"""

# Columns added since the first release, for databases created before them.
ADDED_COLUMNS = [
    ("trades", "stake", "REAL"),
    ("trades", "ride_streak", "INTEGER DEFAULT 0"),
    ("intervals", "source", "TEXT DEFAULT 'live'"),
]


def connect(db_path=DB_PATH):
    db_path.parent.mkdir(parents=True, exist_ok=True)
    db = sqlite3.connect(db_path, timeout=BUSY_TIMEOUT_MS / 1000)
    try:
        db.row_factory = sqlite3.Row
        db.execute(f"PRAGMA busy_timeout={BUSY_TIMEOUT_MS}")
        # WAL lets reports read while the collector writes. Not every
        # filesystem supports it; the old journal is safe too, just slower.
        try:
            mode = db.execute("PRAGMA journal_mode=WAL").fetchone()[0]
        except sqlite3.OperationalError as e:
            mode = str(e)
        if mode != "wal":
            log.warning("WAL journal not enabled: %s", mode)
        # A commit every few seconds is cheap enough to survive power loss.
        db.execute("PRAGMA synchronous=FULL")
        db.executescript(SCHEMA)
        for table, col, decl in ADDED_COLUMNS:
            cols = {r[1] for r in db.execute(f"PRAGMA table_info({table})")}
            if col not in cols:
                db.execute(f"ALTER TABLE {table} ADD COLUMN {col} {decl}")
        db.commit()
    except BaseException:
        db.close()
        raise
    return db


def get_meta(db):
    return {r["key"]: r["value"] for r in db.execute("SELECT * FROM meta")}


def set_meta(db, **values):
    db.executemany("INSERT OR REPLACE INTO meta (key, value) VALUES (?,?)",
                   list(values.items()))
    db.commit()


def heartbeat(db, now, snapshot):
    """Note a successful poll, at most once per HEARTBEAT_SECONDS."""
    last = get_meta(db).get("last_poll_ts")
    if last and abs((now - parse_ts(last)).total_seconds()) < HEARTBEAT_SECONDS:
        return
    values = {"last_poll_ts": now.isoformat()}
    if snapshot:
        values["last_snapshot_ts"] = now.isoformat()
    set_meta(db, **values)

# --------------------------------------------------------------------------
# Strategy + settlement math (pure functions, unit-tested)
# --------------------------------------------------------------------------

def taker_fee(contracts, price):
    """Kalshi quadratic taker fee, rounded up to the cent."""
    raw = FEE_RATE * contracts * price * (1 - price)
    return math.ceil(raw * 100 - 1e-9) / 100  # epsilon: float dust


def entry_signal(strategy, seconds_remaining, yes_ask, no_ask):
    """Return ('yes'|'no', price) if the strategy enters on this snapshot."""
    if not (strategy["window_end"] <= seconds_remaining
            <= strategy["window_start"]):
        return None
    sides = [("yes", yes_ask), ("no", no_ask)]
    sides = [(s, p) for s, p in sides if p is not None and 0 < p < 1]
    if not sides:
        return None
    side, price = max(sides, key=lambda sp: sp[1])
    if price >= strategy["threshold"]:
        return side, price
    return None


def simulate_entry(price, unit_size=UNIT_SIZE):
    """Buy as many whole contracts as unit_size affords at `price`."""
    # Epsilon for float dust: 100 // 0.80 is 124, not 125.
    contracts = int(unit_size / price + 1e-9)
    cost = contracts * price
    fee = taker_fee(contracts, price)
    return contracts, cost, fee


def next_ride_stake(history, unit_size=UNIT_SIZE, max_wins=RIDE_MAX_WINS):
    """Stake + streak for the next ride entry.

    history: settled ride trades oldest->newest, each (won, payout, streak)
    where streak is consecutive wins *before* that trade. A win rolls the
    full payout forward until max_wins consecutive wins, then resets.
    """
    if not history:
        return unit_size, 0
    won, payout, streak = history[-1]
    if won and streak + 1 < max_wins:
        return payout, streak + 1
    return unit_size, 0


def settle_pnl(side, contracts, cost, fee, result):
    won = (side == result)
    payout = float(contracts) if won else 0.0
    return won, payout, payout - cost - fee

# --------------------------------------------------------------------------
# Recorder loop
# --------------------------------------------------------------------------

def record_interval(db, market):
    db.execute(
        "INSERT OR IGNORE INTO intervals (ticker, open_time, close_time,"
        " floor_strike) VALUES (?,?,?,?)",
        (market["ticker"], market["open_time"], market["close_time"],
         fnum(market, "floor_strike")))
    db.commit()


def record_snapshot(db, market, now):
    close = parse_ts(market["close_time"])
    remaining = (close - now).total_seconds()
    snap = {
        "ticker": market["ticker"], "ts": now.isoformat(),
        "seconds_remaining": remaining,
        "yes_bid": fnum(market, "yes_bid_dollars"),
        "yes_ask": fnum(market, "yes_ask_dollars"),
        "no_bid": fnum(market, "no_bid_dollars"),
        "no_ask": fnum(market, "no_ask_dollars"),
        "last_price": fnum(market, "last_price_dollars"),
        "floor_strike": fnum(market, "floor_strike"),
        "volume": fnum(market, "volume_fp"),
        "open_interest": fnum(market, "open_interest_fp"),
    }
    db.execute(
        "INSERT INTO snapshots (ticker, ts, seconds_remaining, yes_bid,"
        " yes_ask, no_bid, no_ask, last_price, floor_strike, volume,"
        " open_interest) VALUES (:ticker,:ts,:seconds_remaining,:yes_bid,"
        " :yes_ask,:no_bid,:no_ask,:last_price,:floor_strike,:volume,"
        " :open_interest)", snap)
    db.commit()
    return snap


def ride_stake(db, strategy_name, now):
    """(stake, streak) for the next ride entry, or None if not yet known.

    The stake depends on the most recent trade, so while that one awaits its
    result we don't know whether there is a payout to roll. If no result has
    come STALE_SECONDS after the close, give up on it and start over.
    """
    last = db.execute(
        "SELECT t.won, t.payout, t.ride_streak, t.settled, i.close_time"
        " FROM trades t LEFT JOIN intervals i ON i.ticker = t.ticker"
        " WHERE t.strategy=? ORDER BY t.entry_ts DESC LIMIT 1",
        (strategy_name,)).fetchone()
    if last is None:
        return next_ride_stake([])
    if last["settled"]:
        return next_ride_stake(
            [(bool(last["won"]), last["payout"], last["ride_streak"])])
    if (last["close_time"] is not None and
            (now - parse_ts(last["close_time"])).total_seconds()
            <= STALE_SECONDS):
        return None
    return next_ride_stake([])


def maybe_enter(db, snap):
    for strat in STRATEGIES:
        already = db.execute(
            "SELECT 1 FROM trades WHERE strategy=? AND ticker=?",
            (strat["name"], snap["ticker"])).fetchone()
        if already:
            continue
        signal = entry_signal(strat, snap["seconds_remaining"],
                              snap["yes_ask"], snap["no_ask"])
        if not signal:
            continue
        side, price = signal
        if strat["sizing"] == "ride":
            sizing = ride_stake(db, strat["name"], parse_ts(snap["ts"]))
            if sizing is None:
                log.debug("%s waiting: previous trade not resolved yet",
                          strat["name"])
                continue  # retried on later snapshots in the window
            stake, streak = sizing
        else:
            stake, streak = UNIT_SIZE, 0
        contracts, cost, fee = simulate_entry(price, stake)
        if contracts < 1:
            continue
        cur = db.execute(
            "INSERT OR IGNORE INTO trades (strategy, ticker, side, entry_ts,"
            " seconds_remaining, stake, ride_streak, price, contracts, cost,"
            " fee) VALUES (?,?,?,?,?,?,?,?,?,?,?)",
            (strat["name"], snap["ticker"], side, snap["ts"],
             snap["seconds_remaining"], stake, streak, price, contracts,
             cost, fee))
        db.commit()
        if cur.rowcount == 0:
            continue  # another recorder process got there first
        log.info(f"{strat['name']} ENTER {side.upper()} "
                 f"{contracts} @ {price:.2f} (stake ${stake:.2f}, "
                 f"cost ${cost:.2f} + fee ${fee:.2f}) in {snap['ticker']} "
                 f"with {snap['seconds_remaining']:.0f}s left")


def settle_finished(db, max_age=None, stop=None):
    """Settle recorded intervals that have closed and Kalshi has resolved.

    max_age: skip intervals that closed more than this many seconds ago.
    stop: StopFlag to check between intervals.
    """
    now = datetime.now(timezone.utc)
    # Newest first: the next ride stake depends on the latest result.
    rows = db.execute(
        "SELECT ticker, close_time FROM intervals WHERE settled=0"
        " ORDER BY close_time DESC").fetchall()
    for row in rows:
        if stop and stop.requested:
            return
        ticker = row["ticker"]
        age = (now - parse_ts(row["close_time"])).total_seconds()
        if age < 0 or (max_age is not None and age > max_age):
            continue
        try:
            market = fetch_market(ticker)
        except Exception as e:
            log.warning("settle check %s failed: %r", ticker, e)
            if isinstance(e, urllib.error.HTTPError) and e.code == 404:
                continue  # only this market is gone; the rest may be fine
            return  # rate-limited or offline: don't hammer, retry next pass
        result = market.get("result") or ""
        if result not in ("yes", "no"):
            continue
        # The strike may not have been published when we first saw the market.
        db.execute(
            "UPDATE intervals SET result=?, expiration_value=?, settled=1,"
            " floor_strike=COALESCE(floor_strike, ?) WHERE ticker=?",
            (result, fnum(market, "expiration_value"),
             fnum(market, "floor_strike"), ticker))
        trades = db.execute(
            "SELECT * FROM trades WHERE ticker=? AND settled=0",
            (ticker,)).fetchall()
        outcomes = []
        for t in trades:
            won, payout, pnl = settle_pnl(
                t["side"], t["contracts"], t["cost"], t["fee"], result)
            db.execute(
                "UPDATE trades SET settled=1, won=?, payout=?, pnl=?"
                " WHERE id=?", (int(won), payout, pnl, t["id"]))
            outcomes.append(f"{t['strategy']} {'WON' if won else 'LOST'} "
                            f"pnl ${pnl:+.2f}")
        db.commit()
        log.info(f"{ticker} resolved {result.upper()}: "
                 f"{', '.join(outcomes) or 'no trades'}")

# --------------------------------------------------------------------------
# Gaps: intervals that came and went while the collector was down
# --------------------------------------------------------------------------

def missed_closes(prev_close, this_close):
    """Quarter hours (unix seconds) after prev_close, before this interval.

    this_close is the close of the interval now open, so the last one that
    could have been missed closed INTERVAL_SECONDS before it.
    """
    first = (epoch(prev_close) // INTERVAL_SECONDS + 1) * INTERVAL_SECONDS
    last = epoch(this_close) - INTERVAL_SECONDS
    return list(range(first, last + 1, INTERVAL_SECONDS))


def detect_gap(db, market, now):
    """Record the gap, if any, before a newly seen market. Returns its size.

    Call before record_interval(), whose commit then stores the gap and the
    interval together: a market already on record has had its gap recorded.
    """
    if db.execute("SELECT 1 FROM intervals WHERE ticker=?",
                  (market["ticker"],)).fetchone():
        return 0
    prev = db.execute("SELECT MAX(close_time) t FROM intervals").fetchone()["t"]
    missed = missed_closes(prev, market["close_time"]) if prev else []
    if missed:
        db.execute(
            "INSERT OR IGNORE INTO gaps (gap_start, gap_end, detected_ts,"
            " intervals_missed) VALUES (?,?,?,?)",
            (iso(epoch(prev)), iso(missed[-1]), now.isoformat(), len(missed)))
    return len(missed)


def gap_missing(db, gap):
    """Quarter hours in this gap that still have no interval row."""
    have = {epoch(r["close_time"]) for r in
            db.execute("SELECT close_time FROM intervals")}
    closes = missed_closes(
        gap["gap_start"], iso(epoch(gap["gap_end"]) + INTERVAL_SECONDS))
    return [c for c in closes if c not in have]


def settled_rows(data, wanted):
    """Interval rows for the resolved markets on an API page we wanted."""
    rows = []
    for m in data.get("markets") or []:
        if (str(m.get("ticker", "")).startswith(SERIES_TICKER + "-")
                and m.get("result") in ("yes", "no")
                and m.get("close_time")
                and epoch(m["close_time"]) in wanted):
            rows.append((m["ticker"], m.get("open_time"), m["close_time"],
                         fnum(m, "floor_strike"),
                         fnum(m, "expiration_value"), m["result"]))
    return rows


def backfill_pass(db, now):
    """Fetch one page of results for one gap. False if the request failed.

    Adds settled intervals only: there are no snapshots or trades for a time
    nobody was watching, and none are made up.
    """
    ts = now.timestamp()
    gap = db.execute(
        "SELECT * FROM gaps WHERE done=0 AND next_try<=?"
        " ORDER BY next_try, id LIMIT 1", (ts,)).fetchone()
    if gap is None:
        return True
    missing = gap_missing(db, gap)
    rows, cursor, pages = [], "", gap["pages"] + 1
    if missing:
        try:
            # +1 in case Kalshi's upper bound is exclusive.
            data = fetch_settled_page(epoch(gap["gap_start"]),
                                      epoch(gap["gap_end"]) + 1,
                                      gap["cursor"])
            rows = settled_rows(data, set(missing))
            if data.get("markets"):
                cursor = str(data.get("cursor") or "")
        except Exception as e:
            log.warning("backfill of gap ending %s failed: %r",
                        gap["gap_end"], e)
            if isinstance(e, urllib.error.HTTPError) and e.code == 400:
                # Perhaps an expired cursor: start this scan over.
                db.execute("UPDATE gaps SET cursor='', pages=0 WHERE id=?",
                           (gap["id"],))
            # Let any other gap go first next time.
            db.execute("UPDATE gaps SET next_try=? WHERE id=?",
                       (ts, gap["id"]))
            db.commit()
            return False
    db.executemany(
        "INSERT OR IGNORE INTO intervals (ticker, open_time, close_time,"
        " floor_strike, expiration_value, result, settled, source)"
        " VALUES (?,?,?,?,?,?,1,'backfill')", rows)
    left = len(gap_missing(db, gap)) if missing else 0
    # In case Kalshi ignores our filters, don't page through all of history.
    if pages >= gap["intervals_missed"] // BACKFILL_PAGE + 3:
        cursor = ""
    done, next_try = 0, ts
    if left == 0:
        done, cursor = 1, ""
    elif not cursor:  # saw everything there is for now
        pages = 0
        done = int(ts - epoch(gap["gap_end"]) > BACKFILL_GIVE_UP_SECONDS)
        # Just-closed intervals' results are usually minutes away.
        recent = ts - epoch(gap["gap_end"]) < 1800
        next_try = ts + (BACKFILL_RECENT_SECONDS if recent
                         else BACKFILL_RETRY_SECONDS)
    backfilled = gap["intervals_missed"] - left
    db.execute(
        "UPDATE gaps SET backfilled=?, done=?, next_try=?, cursor=?, pages=?"
        " WHERE id=?", (backfilled, done, next_try, cursor, pages, gap["id"]))
    db.commit()
    if rows or done:
        note = " (giving up on the rest)" if done and left else ""
        log.info(f"gap {gap['gap_start']} to {gap['gap_end']}: results "
                 f"backfilled for {backfilled} of {gap['intervals_missed']} "
                 f"missed intervals{note}")
    return True


def entry_window_passed(now):
    """True once this quarter hour's entry windows are over.

    Backfill waits for this so a slow request can't cost us an entry.
    """
    remaining = INTERVAL_SECONDS - now.timestamp() % INTERVAL_SECONDS
    return all(remaining < s["window_end"] - 5 for s in STRATEGIES)


def poll_once(db, current):
    """Record one snapshot and trade on it.

    current: ticker seen on the previous poll (None at startup).
    Returns (ticker seen on this poll, seconds to sleep before the next).
    """
    market = fetch_open_market()
    now = datetime.now(timezone.utc)
    if market is None:
        if current is not None:  # say so once, not every 15s for hours
            log.info("no open market (maintenance window?); waiting")
        heartbeat(db, now, snapshot=False)
        return None, 15.0
    if market["ticker"] != current:
        missed = detect_gap(db, market, now)
        record_interval(db, market)
        if missed:
            log.warning("gap: %d interval(s) before %s were not recorded",
                        missed, market["ticker"])
        log.info(f"interval {market['ticker']} "
                 f"target ${fnum(market, 'floor_strike')} "
                 f"closes {market['close_time']}")
    snap = record_snapshot(db, market, now)
    maybe_enter(db, snap)
    heartbeat(db, now, snapshot=True)
    # Poll faster inside strategy windows so entries aren't missed, until
    # every strategy has entered.
    entered = {r["strategy"] for r in db.execute(
        "SELECT strategy FROM trades WHERE ticker=?", (market["ticker"],))}
    in_window = any(s["window_end"] - 5 <= snap["seconds_remaining"]
                    <= s["window_start"] + 5 for s in STRATEGIES
                    if s["name"] not in entered)
    return market["ticker"], 2.0 if in_window else POLL_SECONDS


class StopFlag:
    """Signal handler that only takes note, so no write is cut short."""

    requested = False

    def __call__(self, signum, frame):
        self.requested = True


def pause(seconds, stop=None):
    """Sleep, waking early if asked to stop."""
    if stop is None:
        time.sleep(seconds)
        return
    end = time.monotonic() + seconds
    while not stop.requested and (left := end - time.monotonic()) > 0:
        time.sleep(min(left, 0.5))


def close_quietly(db, checkpoint=False):
    try:
        db.rollback()
        if checkpoint:
            db.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchall()
    except sqlite3.Error as e:  # SQLite recovers the WAL on the next open
        log.warning("closing database: %r", e)
    try:
        db.close()
    except sqlite3.Error as e:
        log.warning("closing database: %r", e)


def run(db, db_path=None, stop=None):
    """Record until `stop` (a StopFlag) is set, or forever.

    db_path: if given, (re)connect here at startup (db=None) and after any
    database error, and close the connection on the way out.
    """
    log.info(f"recording {SERIES_TICKER} every {POLL_SECONDS:.0f}s "
             f"(simulation only, ${UNIT_SIZE:.0f} units)")
    conn = [db]  # a list, so cleanup sees whichever connection is current
    try:
        record_forever(conn, db_path, stop)
    finally:
        if db_path is not None and conn[0] is not None:
            close_quietly(conn[0], checkpoint=True)
    log.info("stopped")


def record_forever(conn, db_path, stop):
    current = None
    failures = 0
    started = False
    next_settle = next_old_settle = next_backfill = time.monotonic()
    backfill_delay = BACKFILL_SECONDS
    while not (stop and stop.requested):
        try:
            if conn[0] is None:
                conn[0] = connect(db_path)
            db = conn[0]
            if not started:
                set_meta(db, version=VERSION, collector_started_ts=datetime.now(
                    timezone.utc).isoformat())
                started = True
            tick = time.monotonic()
            # Poll first: after a restart, don't let a pile of settlement
            # checks hold up recording. If it fails, send nothing else.
            current, delay = poll_once(db, current)
            if failures:
                log.info("polling again after %d failed attempt(s)", failures)
            failures = 0
            now = datetime.now(timezone.utc)
            # Kalshi posts results some time after the close, so keep checking
            # rather than only at rollover: the ride strategy needs the result
            # before its next entry window, ~2 minutes after the close.
            if tick >= next_settle:
                next_settle = tick + SETTLE_SECONDS
                max_age = STALE_SECONDS
                if tick >= next_old_settle and entry_window_passed(now):
                    next_old_settle = tick + OLD_SETTLE_SECONDS
                    max_age = None
                settle_finished(db, max_age, stop)
                if stop and stop.requested:
                    break
            if tick >= next_backfill and entry_window_passed(now):
                next_backfill = tick + backfill_delay
                if backfill_pass(db, now):
                    backfill_delay = BACKFILL_SECONDS
                else:
                    backfill_delay = min(backfill_delay * 2,
                                         BACKFILL_MAX_DELAY)
                next_backfill = tick + backfill_delay
        except Exception as e:  # API or SQLite trouble: keep recording
            failures += 1
            delay = retry_delay(failures, e, datetime.now(timezone.utc))
            expected = isinstance(e, (OSError, sqlite3.Error, ValueError,
                                      http.client.HTTPException))
            log.warning("poll failed: %r; retrying in %.1fs", e, delay,
                        exc_info=not expected)
            recover(conn, db_path, e)
        pause(delay, stop)


def recover(conn, db_path, error):
    """Undo any half-done write; replace a connection that may be broken."""
    if conn[0] is None:
        return
    try:
        conn[0].rollback()
    except sqlite3.Error as e:
        log.warning("rollback failed: %r", e)
        error = e
    if db_path is not None and isinstance(error, sqlite3.Error):
        close_quietly(conn[0])
        conn[0] = None

# --------------------------------------------------------------------------
# Reporting
# --------------------------------------------------------------------------

def standings(db):
    out = []
    for strat in STRATEGIES:
        row = db.execute(
            "SELECT COUNT(*) n, COALESCE(SUM(won),0) wins,"
            " COALESCE(SUM(pnl),0) pnl, COALESCE(SUM(cost+fee),0) staked"
            " FROM trades WHERE strategy=? AND settled=1",
            (strat["name"],)).fetchone()
        open_n = db.execute(
            "SELECT COUNT(*) n FROM trades WHERE strategy=? AND settled=0",
            (strat["name"],)).fetchone()["n"]
        out.append((strat, row, open_n))
    return out


def print_standings(db):
    print(f"\nStrategy standings (${UNIT_SIZE:.0f} simulated units, "
          f"fees modeled):")
    print(f"{'strategy':<12} {'trades':>6} {'win%':>6} {'P&L':>10} "
          f"{'ROI':>7} {'open':>5}")
    for strat, row, open_n in standings(db):
        n, wins, pnl, staked = row["n"], row["wins"], row["pnl"], row["staked"]
        winpct = f"{100*wins/n:.0f}%" if n else "—"
        roi = f"{100*pnl/staked:+.1f}%" if staked else "—"
        extra = ""
        if strat["sizing"] == "ride":
            sizing = ride_stake(db, strat["name"], datetime.now(timezone.utc))
            extra = ("  next stake pending open trade" if sizing is None else
                     f"  next stake ${sizing[0]:.2f} (streak {sizing[1]})")
        print(f"{strat['name']:<12} {n:>6} {winpct:>6} ${pnl:>+9.2f} "
              f"{roi:>7} {open_n:>5}{extra}")


def cmd_status(db):
    market = None
    try:
        market = fetch_open_market()
        if market is None:
            print("No open market right now.")
    except Exception as e:
        print(f"Live fetch failed: {e}")
    if market:
        now = datetime.now(timezone.utc)
        remaining = (parse_ts(market["close_time"]) - now).total_seconds()
        print(f"Live interval {market['ticker']}")
        print(f"  target (floor strike): ${fnum(market, 'floor_strike')}")
        print(f"  closes {market['close_time']} "
              f"({remaining/60:.1f} min remaining)")
        print(f"  YES bid/ask {fnum(market,'yes_bid_dollars')}/"
              f"{fnum(market,'yes_ask_dollars')}   "
              f"NO bid/ask {fnum(market,'no_bid_dollars')}/"
              f"{fnum(market,'no_ask_dollars')}   "
              f"last {fnum(market,'last_price_dollars')}")
    counts = db.execute(
        "SELECT (SELECT COUNT(*) FROM intervals) i,"
        " (SELECT COUNT(*) FROM snapshots) s,"
        " (SELECT COUNT(*) FROM trades) t").fetchone()
    print(f"\nRecorded: {counts['i']} intervals, {counts['s']} snapshots, "
          f"{counts['t']} simulated trades")
    print_standings(db)


def cmd_report(db):
    print_standings(db)
    print("\nRecent intervals:")
    for r in db.execute(
            "SELECT * FROM intervals ORDER BY close_time DESC LIMIT 12"):
        result = (r["result"] or "pending").upper()
        print(f"  {r['ticker']}  target ${r['floor_strike']}  "
              f"final {r['expiration_value']}  -> {result}")
    print("\nRecent trades:")
    for r in db.execute(
            "SELECT * FROM trades ORDER BY entry_ts DESC LIMIT 15"):
        outcome = ("open" if not r["settled"]
                   else f"{'WON' if r['won'] else 'LOST'} ${r['pnl']:+.2f}")
        print(f"  {r['strategy']:<12} {r['ticker']} {r['side'].upper()} "
              f"{r['contracts']} @ {r['price']:.2f}  {outcome}")


# --------------------------------------------------------------------------
# Profitability
# --------------------------------------------------------------------------

def coverage(db, now, since=None):
    """How many of the quarter hours that have closed did we record?

    Counts from the first live-recorded interval (or `since`, if later).
    Returns None if nothing recorded has closed yet. "watched" counts live
    intervals with a snapshot inside the entry window: the only ones a
    strategy could have traded.
    """
    end = now.timestamp()
    start = since.timestamp() if since else 0
    live, backfilled = {}, set()
    for r in db.execute("SELECT ticker, close_time, source FROM intervals"):
        if r["source"] == "backfill":
            backfilled.add(epoch(r["close_time"]))
        else:
            live[r["ticker"]] = epoch(r["close_time"])
    first = min(live.values(), default=None)
    if first is None or first > end:
        return None
    expected = {c for c in range(first, int(end) + 1, INTERVAL_SECONDS)
                if c > start}
    seen = expected & set(live.values())
    filled = (expected & backfilled) - seen
    window = {r["ticker"] for r in db.execute(
        "SELECT DISTINCT ticker FROM snapshots"
        " WHERE seconds_remaining BETWEEN ? AND ?",
        (min(s["window_end"] for s in STRATEGIES),
         max(s["window_start"] for s in STRATEGIES)))}
    watched = expected & {c for t, c in live.items() if t in window}
    return {"first": first, "last": max([*live.values(), *backfilled]),
            "expected": len(expected), "live": len(seen),
            "backfilled": len(filled), "watched": len(watched),
            "missed": len(expected) - len(seen) - len(filled)}


def collector_health(db, now):
    last = get_meta(db).get("last_poll_ts")
    if last is None:
        return "no heartbeat recorded yet"
    age = (now - parse_ts(last)).total_seconds()
    state = "alive" if age <= ALIVE_SECONDS else "NOT RUNNING?"
    return f"{state} (last successful poll {duration(age)} ago)"


def duration(seconds):
    if seconds < 120:
        return f"{seconds:.0f}s"
    if seconds < 7200:
        return f"{seconds / 60:.0f}m"
    if seconds < 172800:
        return f"{seconds / 3600:.1f}h"
    return f"{seconds / 86400:.1f}d"


def settled_trades(db, strategy_name):
    """Settled trades in the order their intervals closed."""
    return db.execute(
        "SELECT t.*, COALESCE(i.close_time, t.entry_ts) AS closed_at"
        " FROM trades t LEFT JOIN intervals i ON i.ticker = t.ticker"
        " WHERE t.strategy=? AND t.settled=1 ORDER BY closed_at, t.id",
        (strategy_name,)).fetchall()


def equity_curve(trades):
    """[(closed_at, cumulative P&L)] after each settled trade."""
    points, total = [], 0.0
    for t in trades:
        total += t["pnl"]
        points.append((t["closed_at"], total))
    return points


def trade_stats(trades):
    n = len(trades)
    stats = {"n": n, "wins": sum(t["won"] for t in trades),
             "pnl": sum(t["pnl"] for t in trades),
             "staked": sum(t["cost"] + t["fee"] for t in trades)}
    if n:
        stats["rate"] = stats["wins"] / n
        stats["price"] = sum(t["price"] for t in trades) / n
        # A contract pays $1, so a trade breaks even when its chance of
        # winning equals what one contract cost including the fee.
        stats["breakeven"] = sum(
            (t["cost"] + t["fee"]) / t["contracts"] for t in trades) / n
        stats["first_entry"] = min(t["entry_ts"] for t in trades)
    return stats


def wilson_interval(wins, n, z=1.96):
    """95% CI for a win rate; unlike ±1.96 SE it holds up at 0% and 100%."""
    p = wins / n
    denom = 1 + z * z / n
    mid = (p + z * z / (2 * n)) / denom
    half = z / denom * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n))
    return mid - half, mid + half


def trades_needed(p, margin, z=1.96):
    """Trades for a 95% CI of about ±margin on a win rate near p."""
    return math.ceil(z * z * p * (1 - p) / margin ** 2)


def money(x):
    return f"{'-' if x < 0 else '+'}${abs(x):.2f}"


def verdict(name, stats, now):
    """Plain-English read on one strategy, claiming no more than n supports."""
    n = stats["n"]
    if n == 0:
        return f"{name}: no settled trades yet — nothing to conclude."
    be = stats["breakeven"]
    lo, hi = wilson_interval(stats["wins"], n)
    lead = (f"{name}: {money(stats['pnl'])} over n={n} trades (win rate "
            f"{100 * stats['rate']:.1f}% vs ~{100 * be:.1f}% breakeven, "
            f"95% CI {100 * lo:.0f}–{100 * hi:.0f}%) — ")
    if n >= MIN_CONCLUSIVE_TRADES:
        if lo > be and stats["pnl"] > 0:
            return lead + ("evidence of a profit after fees: breakeven is "
                           "below the whole CI. Past results only; see the "
                           "caveats.")
        if hi < be and stats["pnl"] < 0:
            return lead + ("evidence it LOSES money after fees: breakeven "
                           "is above the whole CI.")
        lead += "inconclusive: "
        if lo <= be <= hi:
            lead += "can't be told apart from breakeven yet"
        else:
            lead += "win rate and P&L point in different directions"
    else:
        lead += "sample too small to conclude"
    p = min(max(be, 0.05), 0.95)
    for margin in (0.05, 0.025, 0.01):
        more = trades_needed(p, margin) - n
        if more > 0:
            lead += f"; roughly {more} more trades"
            days = (now - parse_ts(stats["first_entry"])
                    ).total_seconds() / 86400
            if n >= 10 and days >= 0.25:
                lead += f" (~{math.ceil(more / (n / days))} days)"
            return lead + f" before a ±{100 * margin:g}% win-rate read."
    return lead + "."


CAVEATS = (
    "Caveats: simulated fills assume the full stake fills at the quoted ask.\n"
    "Checking a 95% CI every day will eventually show a false positive; trust\n"
    "a result that persists. Both strategies take the same entries, so they\n"
    "are not independent evidence.")


def sparkline(values, width=60):
    if len(values) > width:
        step = (len(values) - 1) / (width - 1)
        values = [values[round(i * step)] for i in range(width)]
    lo, hi = min(values), max(values)
    span = (hi - lo) or 1
    return "".join("▁▂▃▄▅▆▇█"[int((v - lo) / span * 7)] for v in values)


def ride_note(db, strat, now):
    if strat["sizing"] != "ride":
        return None
    sizing = ride_stake(db, strat["name"], now)
    if sizing is None:
        return "pending open trade"
    return f"${sizing[0]:.2f} (streak {sizing[1]})"


def print_coverage(db, now):
    print("Collection coverage")
    print(f"  collector: {collector_health(db, now)}")
    meta = get_meta(db)
    if "collector_started_ts" in meta:
        print(f"  started {meta['collector_started_ts']}, last snapshot "
              f"{meta.get('last_snapshot_ts', 'never')}, "
              f"version {meta.get('version')}")
    cov = coverage(db, now)
    snaps = db.execute("SELECT COUNT(*) n FROM snapshots").fetchone()["n"]
    if cov is None:
        print(f"  no completed intervals yet; {snaps} snapshots")
        return
    pct = 100 / cov["expected"]
    print(f"  first interval closed {iso(cov['first'])}, "
          f"last closes {iso(cov['last'])}; {snaps} snapshots")
    print(f"  {cov['expected']} quarter hours since then: "
          f"{cov['live']} live ({pct * cov['live']:.1f}%), "
          f"{cov['backfilled']} backfilled, {cov['missed']} missed")
    print(f"  entry window watched in {cov['watched']} "
          f"({pct * cov['watched']:.1f}%) — only these could be traded")
    gaps = db.execute("SELECT * FROM gaps ORDER BY id DESC").fetchall()
    if gaps:
        print(f"  {len(gaps)} gap(s) recorded; most recent:")
        for g in gaps[:5]:
            print(f"    {g['gap_start']} to {g['gap_end']}: "
                  f"{g['intervals_missed']} intervals, "
                  f"{g['backfilled']} results backfilled")
    if cov["missed"] or cov["backfilled"]:
        print("  Backfilled intervals have results but no trades. Missed ones "
              "include any\n  Kalshi maintenance, when there may be no market.")


def print_strategy(db, strat, now):
    trades = settled_trades(db, strat["name"])
    s = trade_stats(trades)
    print(f"\n{strat['name']}: {s['n']} settled trades, "
          f"{s['wins']} wins, P&L {money(s['pnl'])}")
    note = ride_note(db, strat, now)
    if note:
        print(f"  next stake {note}")
    if s["n"] == 0:
        return s
    lo, hi = wilson_interval(s["wins"], s["n"])
    se = math.sqrt(s["rate"] * (1 - s["rate"]) / s["n"])
    print(f"  win rate {100 * s['rate']:.1f}% (SE {100 * se:.1f}%, 95% CI "
          f"{100 * lo:.1f}–{100 * hi:.1f}%); "
          f"breakeven {100 * s['breakeven']:.1f}%")
    print(f"  staked ${s['staked']:.2f} incl. fees, "
          f"ROI {100 * s['pnl'] / s['staked']:+.1f}%, "
          f"avg entry price {s['price']:.3f}")
    points = equity_curve(trades)
    print(f"  equity {sparkline([total for _, total in points])}")
    print("  last points:")
    recent = [f"{parse_ts(ts):%m-%d %H:%M} {money(total)}"
              for ts, total in points[-20:]]
    for i in range(0, len(recent), 4):
        print("    " + "   ".join(recent[i:i + 4]))
    return s


def cmd_profit(db, now=None):
    now = now or datetime.now(timezone.utc)
    print("SIMULATION ONLY — no real orders. Times are UTC.\n")
    print_coverage(db, now)
    stats = [(strat, print_strategy(db, strat, now)) for strat in STRATEGIES]
    print("\nVerdict")
    for strat, s in stats:
        print("  " + verdict(strat["name"], s, now))
    print("\n" + CAVEATS)


def cmd_csv(db):
    print("date,strategy,cumulative_pnl")
    for strat in STRATEGIES:
        for ts, total in equity_curve(settled_trades(db, strat["name"])):
            print(f"{ts},{strat['name']},{total:.2f}")


def coverage_line(cov):
    if cov is None or not cov["expected"]:
        return "no completed intervals yet"
    return (f"{cov['live']}/{cov['expected']} intervals live "
            f"({100 * cov['live'] / cov['expected']:.0f}%), "
            f"{cov['backfilled']} backfilled, {cov['missed']} missed")


def cmd_summary(db, now=None):
    now = now or datetime.now(timezone.utc)
    day_ago = now - timedelta(days=1)
    print(f"Kalshi BTC 15m paper experiment — {now:%Y-%m-%d %H:%M} UTC "
          f"(simulation only)")
    print(f"Collector: {collector_health(db, now)}")
    print(f"Last 24h: {coverage_line(coverage(db, now, since=day_ago))}")
    for strat in STRATEGIES:
        trades = settled_trades(db, strat["name"])
        s = trade_stats([t for t in trades
                         if parse_ts(t["closed_at"]) > day_ago])
        line = (f"  {strat['name']}: {s['n']} trades, {s['wins']} won, "
                f"{money(s['pnl'])}")
        note = ride_note(db, strat, now)
        print(line + (f"; next stake {note}" if note else ""))
    print(f"All time: {coverage_line(coverage(db, now))}")
    for strat in STRATEGIES:
        s = trade_stats(settled_trades(db, strat["name"]))
        print("  " + verdict(strat["name"], s, now))


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("command", choices=["run", "status", "report",
                                            "profit", "summary"])
    parser.add_argument("--db", default=str(DB_PATH), help="SQLite path")
    parser.add_argument("--log-file", help="run: also log here (rotated)")
    parser.add_argument("--csv", action="store_true",
                        help="profit: print the equity curve as CSV")
    parser.add_argument("--daily", action="store_true",
                        help="profit: same as the summary command")
    args = parser.parse_args(argv)
    if args.command == "run":
        setup_logging(args.log_file)
        stop = StopFlag()
        signal.signal(signal.SIGTERM, stop)
        signal.signal(signal.SIGINT, stop)
        run(None, Path(args.db), stop)  # connects, retrying if it must
        return 0
    try:
        db = connect(Path(args.db))
    except sqlite3.Error as e:
        print(f"Can't open {args.db}: {e} (the collector's files belong to "
              f"root; try sudo)", file=sys.stderr)
        return 1
    try:
        if args.command == "status":
            cmd_status(db)
        elif args.command == "report":
            cmd_report(db)
        elif args.command == "summary" or (args.daily and not args.csv):
            cmd_summary(db)
        elif args.csv:
            cmd_csv(db)
        else:
            cmd_profit(db)
    finally:
        db.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
