# Kalshi BTC 15-Minute Tracker

A paper-trading experiment: record **every** Kalshi BTC 15-minute interval
(series `KXBTC15M`, "BTC price up in next 15 mins?") in real time, and run a
few entry strategies against the observed prices at a fixed **$100 simulated
unit size** to see which, if any, actually makes money after fees.

**Simulation only.** Public market data, no account, no credentials, no
orders — ever. This is a measurement tool, not a trading bot.

It is meant to run unattended for weeks as a systemd service, accumulating
evidence in a database. No dependencies beyond Python 3.10+ (standard library
only), except that the optional public copy needs `psycopg`.

## Is it profitable?

```bash
python3 tracker.py profit          # coverage, per-strategy stats, verdict
python3 tracker.py profit --csv    # equity curve: date,strategy,cumulative_pnl
python3 tracker.py summary         # last-24h digest (same as profit --daily)
python3 tracker.py status          # live interval + strategy standings
python3 tracker.py report          # standings + recent intervals and trades
```

All are safe while the collector runs (use `sudo` if the database isn't
readable: the service runs as root). The verdict compares the win rate's 95%
confidence interval (Wilson) with the breakeven rate — the average cost of a
contract including its fee. It stays "too small to conclude" below 100 trades
and "inconclusive" while breakeven is inside the interval, and estimates how
many more trades a useful read needs.

## Continuous collection

```bash
sudo sh deploy/install.sh                     # collector + dashboard
systemctl status kalshi-btc15-tracker         # is it running?
```

Installing is idempotent, and leaves alone any service already running the
current code. After the VM is replaced, or the code or a unit
file changes, run it again; collection resumes from the existing
database. To run in the foreground instead: `python3 tracker.py run
[--log-file PATH]` (Ctrl-C stops). Don't run both.

| What | Where |
| --- | --- |
| Database (SQLite, WAL mode) | `data/tracker.db` (+ `-wal`, `-shm` while running) |
| Log (rotated, 5 MB × 3 old files) | `data/collector.log` |
| Unit file | `/etc/systemd/system/kalshi-btc15-tracker.service` |

Back the database up with `sqlite3 data/tracker.db ".backup copy.db"` rather
than by copying the file while the collector runs.

**To stop for good**, leave the marker file that the unit, the installer and
the VM's recovery hook all check, then stop the service:

```bash
sudo touch data/collector.disabled
sudo systemctl stop kalshi-btc15-tracker
sudo systemctl disable kalshi-btc15-tracker
```

To start again, `sudo rm data/collector.disabled` and rerun the installer.

The marker only stops collection. The dashboard keeps serving what has been
recorded, and the installer still installs it.

## Dashboard

A live web page (dark, phone-friendly, no external assets) over the same
database. `deploy/install.sh` runs it 24/7 as `kalshi-btc15-dashboard`, on
port **8765** of every interface. To run it by hand:

```bash
python3 dashboard.py               # http://127.0.0.1:8765/
python3 dashboard.py --host 0.0.0.0 --port 9000 --db data/tracker.db
```

`DASHBOARD_HOST`, `DASHBOARD_PORT` and `DASHBOARD_DB` set the same options.

It shows the live interval (countdown, target, prices, entry window, what each
strategy has done), each strategy's results for today / last 7 days / all
time, P&L and win-rate charts, recent trades and intervals, and collector
health. Days start at midnight US Eastern; "last 7 days" is today and the six
days before; a trade counts when its interval closes. The page refreshes every
2 seconds.

| Path | What |
| --- | --- |
| `/` | the page (`dashboard.html`) |
| `/api/state` | everything on the page, as JSON |
| `/api/health` | 200 while the dashboard is up, with the collector's status |

It opens SQLite read-only, so it can't change the database or block the
collector.

**Access:** it is served from the VM, so it is reachable only from machines
that can reach the VM on port 8765. There is no login: anyone who can reach the
port can view it. For a public URL, see below.

## Public deployment

```
collector -> data/tracker.db -> sync_state.py -> Neon Postgres -> dashboard.py
        (on the VM: the source of truth)           (one row)       (on Render)
```

`sync_state.py` copies the dashboard's state (not the database) to the single
row of `kalshi_dashboard_state`. `dashboard.py` with `DATABASE_URL` set serves
that row instead of SQLite. Anyone with the URL can view it.

The public copy is only as new as the last sync. Ages, the countdown, price
freshness and heartbeat age are worked out again for each request. The page
always says when it was last updated and shows the collector's status as of
then; a red STALE banner appears when the sync is over 20 minutes old. (In the
API, `collector.status` goes by the heartbeat's age now, so between syncs it
drifts to `down`; `hosted.collector_at_sync` and `alert` don't.) With no row,
or no Postgres, the page says so and shows no data.

1. **Neon:** create a project and copy its connection string.
2. **Render:** New > Blueprint, pick this repo (`render.yaml`), and enter the
   connection string as `DATABASE_URL`.
3. **VM:** put `DATABASE_URL=<connection string>` in `data/sync.env` (git
   ignores `data/`; never commit it) and `chmod 600` it. Then rerun the
   installer, which sets up `.venv` and the `kalshi-btc15-sync` service:

   ```bash
   sudo sh deploy/install.sh
   journalctl -u kalshi-btc15-sync
   ```

By hand: `.venv/bin/python sync_state.py --once` (or `--interval SECONDS`).
`KALSHI_DATABASE_URL` takes precedence over `DATABASE_URL`, and the real
environment over `data/sync.env`. If a proxy is set (`https_proxy`), the sync
reaches Postgres through it.

**Sync interval:** 900 seconds, deliberately. Neon's free plan allows 100
CU-hours per project a month, and its compute (at least 0.25 CU) sleeps after
5 idle minutes. Each sync keeps it awake for about 5 minutes: some 60 CU-hours
a month, too much to shorten in a project shared with something else. A
dedicated Neon project allows a shorter interval, to about 600 seconds (90
CU-hours). Under 300 seconds it would never sleep (180 CU-hours), which is over
the free quota for any project. Reads count too: Postgres also stays awake
while the Render service is awake.

**Render's free plan** stops the service after 15 minutes without visitors; the
next visit takes up to a minute to wake it. Collection and syncing carry on
regardless. Don't add a pinger to keep it awake: that would use up Neon's quota.

**To check it:**

```bash
curl https://YOUR-SERVICE.onrender.com/api/health   # "database":true, sync_age_seconds
curl https://YOUR-SERVICE.onrender.com/api/state    # "ready":true, "hosted":{...}
```

`/api/health` is 200 whenever the server is up; `"database":false` means that
nothing has been synced or Postgres can't be reached (see `reason`).

## Coverage and gaps

A collector that was down can't say what it would have traded, so the report
shows coverage next to profitability:

- **live** — recorded as it happened. Of these, "entry window watched" counts
  the ones with a snapshot 13:00–12:30 before the close, the only ones a
  strategy could have traded.
- **backfilled** — missed, but the result was fetched from Kalshi afterwards
  (`intervals.source = 'backfill'`). No snapshots, no trades: none are ever
  made up.
- **missed** — no record. Includes Kalshi's maintenance windows, when there
  may have been no market at all.

Each outage is a row in the `gaps` table. Backfill makes one request a minute
at most, outside the entry window, slows down on errors, and stops retrying a
day after the gap. Live intervals left unsettled by an outage are settled at
the next startup.

## Strategies

Defined in one place — `STRATEGIES` at the top of `tracker.py`. Both
strategies share the same entry rule: once per interval, the first snapshot
with 13:00–12:30 remaining where one side's ask price is ≥ 60%, buy that
side (simulated fill at the ask) and hold to settlement. They differ only
in sizing, so the comparison is apples-to-apples:

- **`flat`** — $100 every interval.
- **`ride`** — start at $100; on a win, roll the full payout into the next
  interval (win ~$150, enter with $150; win ~$300, take profit and reset
  to $100). A loss resets to $100. `RIDE_MAX_WINS` controls how many
  consecutive wins ride before the reset (default 2, per the example).
  An interval with no entry doesn't break a ride; the payout rolls into the
  next entry. If the previous trade's result isn't posted yet, `ride` waits
  for it and enters on a later snapshot in the window, or sits that interval
  out (after an hour without a result it restarts at $100).

## Settlement and fees

Each interval resolves Yes if the 60-second average of CF Benchmarks' BRTI
before the close is at least the same average before the open (the open
average is published as the market's target / `floor_strike`). Winning
contracts pay $1. Fees use Kalshi's published quadratic taker formula,
`ceil(0.07 × contracts × price × (1 − price))` to the cent — verified
against the official fee table (100 contracts @ $0.50 → $1.75). The series
fee multiplier is 1 (`GET /series/KXBTC15M`).

## API notes (verified live, Dec 2026)

- Base: `https://external-api.kalshi.com/trade-api/v2` — market-data
  endpoints are **public, no auth**.
- Current interval: `GET /markets?series_ticker=KXBTC15M&status=open`
- One market (incl. `result`, `expiration_value` after settlement):
  `GET /markets/{ticker}`
- Prices come as dollar strings: `yes_bid_dollars`, `yes_ask_dollars`,
  `no_bid_dollars`, `no_ask_dollars`, `last_price_dollars`.
- Intervals close on the quarter hour (:00/:15/:30/:45 ET) and the next
  opens immediately; one window is open at a time. Trading pauses during
  Kalshi's Thursday 3–5am ET maintenance — the tracker waits it out.
- Polling every 5s (2s inside strategy windows, until both have entered) —
  2s sustained polling drew HTTP 429s in live testing. Failed polls back off
  exponentially with jitter, up to about a minute, but wake for the entry
  window. A `Retry-After` (up to 5 minutes) holds back every request.
- **Not verified live:** backfill uses `GET /markets?series_ticker=…&status=
  settled&min_close_ts=…&max_close_ts=…&limit=…&cursor=…` (unix seconds).
  Kalshi may refuse `status=settled` with close-time filters; on HTTP 400 the
  request is repeated without `status`. Results are checked either way.

## Tests

```bash
python3 -m unittest discover tests
```

Covers the installer (with stub system commands), entry-window/threshold logic, fee math against Kalshi's table, ride
sizing, settlement, recorder-loop error handling, gaps and backfill, database
upgrades, shutdown, the profitability report, the dashboard's API (which is
tested over loopback), and the public copy and its sync. No network access.
