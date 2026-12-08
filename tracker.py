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
"""

import argparse
import json
import math
import sqlite3
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

# --------------------------------------------------------------------------
# Config — everything tunable lives here.
# --------------------------------------------------------------------------

API_BASE = "https://external-api.kalshi.com/trade-api/v2"
SERIES_TICKER = "KXBTC15M"
DB_PATH = Path(__file__).parent / "data" / "tracker.db"
POLL_SECONDS = 5.0          # snapshot cadence (2s polling drew HTTP 429s)
SETTLE_SECONDS = 30.0       # how often to check just-closed intervals
OLD_SETTLE_SECONDS = 900.0  # how often to also check STALE_SECONDS-old ones
STALE_SECONDS = 3600.0      # closed this long without a result: stop waiting
UNIT_SIZE = 100.0           # simulated dollars per entry
FEE_RATE = 0.07             # Kalshi quadratic taker fee: ceil(0.07*C*P*(1-P))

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

# --------------------------------------------------------------------------
# Kalshi public API (no auth for market data)
# --------------------------------------------------------------------------

def api_get(path):
    req = urllib.request.Request(
        API_BASE + path, headers={"User-Agent": "kalshi-btc15-tracker/1.0"})
    with urllib.request.urlopen(req, timeout=15) as resp:
        return json.loads(resp.read().decode())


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


def parse_ts(s):
    return datetime.fromisoformat(s.replace("Z", "+00:00"))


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
    result TEXT, settled INTEGER DEFAULT 0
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
"""


def connect(db_path=DB_PATH):
    db_path.parent.mkdir(parents=True, exist_ok=True)
    db = sqlite3.connect(db_path)
    db.row_factory = sqlite3.Row
    db.executescript(SCHEMA)
    cols = {r[1] for r in db.execute("PRAGMA table_info(trades)")}
    for col, decl in [("stake", "REAL"), ("ride_streak", "INTEGER DEFAULT 0")]:
        if col not in cols:
            db.execute(f"ALTER TABLE trades ADD COLUMN {col} {decl}")
    db.commit()
    return db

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
                print(f"[{snap['ts']}] {strat['name']} waiting: previous "
                      f"trade not resolved yet", flush=True)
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
        print(f"[{snap['ts']}] {strat['name']} ENTER {side.upper()} "
              f"{contracts} @ {price:.2f} (stake ${stake:.2f}, "
              f"cost ${cost:.2f} + fee ${fee:.2f}) "
              f"in {snap['ticker']} with {snap['seconds_remaining']:.0f}s left",
              flush=True)


def settle_finished(db, max_age=None):
    """Settle recorded intervals that have closed and Kalshi has resolved.

    max_age: skip intervals that closed more than this many seconds ago.
    """
    now = datetime.now(timezone.utc)
    # Newest first: the next ride stake depends on the latest result.
    rows = db.execute(
        "SELECT ticker, close_time FROM intervals WHERE settled=0"
        " ORDER BY close_time DESC").fetchall()
    for row in rows:
        ticker = row["ticker"]
        age = (now - parse_ts(row["close_time"])).total_seconds()
        if age < 0 or (max_age is not None and age > max_age):
            continue
        try:
            market = fetch_market(ticker)
        except Exception as e:
            print(f"settle check {ticker} failed: {e}", flush=True)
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
        for t in trades:
            won, payout, pnl = settle_pnl(
                t["side"], t["contracts"], t["cost"], t["fee"], result)
            db.execute(
                "UPDATE trades SET settled=1, won=?, payout=?, pnl=?"
                " WHERE id=?", (int(won), payout, pnl, t["id"]))
            print(f"[{ticker}] resolved {result.upper()} — {t['strategy']} "
                  f"{'WON' if won else 'LOST'} pnl ${pnl:+.2f}", flush=True)
        db.commit()


def poll_once(db, current):
    """Record one snapshot and trade on it.

    current: ticker seen on the previous poll (None at startup).
    Returns (ticker seen on this poll, seconds to sleep before the next).
    """
    market = fetch_open_market()
    now = datetime.now(timezone.utc)
    if market is None:
        print("No open market (maintenance window?); waiting…", flush=True)
        return current, 15.0
    if market["ticker"] != current:
        record_interval(db, market)
        print(f"[{now.isoformat()}] interval {market['ticker']} "
              f"target ${fnum(market, 'floor_strike')} "
              f"closes {market['close_time']}", flush=True)
    snap = record_snapshot(db, market, now)
    maybe_enter(db, snap)
    # Poll faster inside strategy windows so entries aren't missed.
    in_window = any(s["window_end"] - 5 <= snap["seconds_remaining"]
                    <= s["window_start"] + 5 for s in STRATEGIES)
    return market["ticker"], 2.0 if in_window else POLL_SECONDS


def run(db):
    print(f"Recording {SERIES_TICKER} every {POLL_SECONDS:.0f}s "
          f"(simulation only, ${UNIT_SIZE:.0f} units). Ctrl-C to stop.",
          flush=True)
    current = None
    backoff = 10
    next_settle = next_old_settle = time.monotonic()
    while True:
        try:
            # Kalshi posts results some time after the close, so keep checking
            # rather than only at rollover: the ride strategy needs the result
            # before its next entry window, ~2 minutes after the close.
            tick = time.monotonic()
            if tick >= next_settle:
                next_settle = tick + SETTLE_SECONDS
                max_age = STALE_SECONDS
                if tick >= next_old_settle:
                    next_old_settle = tick + OLD_SETTLE_SECONDS
                    max_age = None
                settle_finished(db, max_age)
            current, delay = poll_once(db, current)
            backoff = 10
        except Exception as e:  # API or SQLite trouble: keep recording
            db.rollback()
            delay = backoff
            backoff = min(backoff * 2, 120)
            print(f"poll failed: {e!r}; retrying in {delay}s", flush=True)
        time.sleep(delay)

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


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("command", choices=["run", "status", "report"])
    parser.add_argument("--db", default=str(DB_PATH), help="SQLite path")
    args = parser.parse_args(argv)
    db = connect(Path(args.db))
    if args.command == "run":
        try:
            run(db)
        except KeyboardInterrupt:
            print("\nStopped.")
    elif args.command == "status":
        cmd_status(db)
    else:
        cmd_report(db)
    return 0


if __name__ == "__main__":
    sys.exit(main())
