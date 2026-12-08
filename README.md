# Kalshi BTC 15-Minute Tracker

A paper-trading experiment: record **every** Kalshi BTC 15-minute interval
(series `KXBTC15M`, "BTC price up in next 15 mins?") in real time, and run a
few entry strategies against the observed prices at a fixed **$100 simulated
unit size** to see which, if any, actually makes money after fees.

**Simulation only.** Public market data, no account, no credentials, no
orders — ever. This is a measurement tool, not a trading bot.

## Quickstart

No dependencies beyond Python 3.10+ (standard library only).

```bash
python3 tracker.py run       # record intervals + paper-trade (Ctrl-C stops)
python3 tracker.py status    # live interval + strategy standings
python3 tracker.py report    # standings + recent intervals and trades
```

Leave `run` going and it rolls from interval to interval, settling each one
when Kalshi resolves it. Data lands in `data/tracker.db` (SQLite).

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
- Polling every 5s (2s inside strategy windows) with exponential backoff
  on errors — 2s sustained polling drew HTTP 429s in live testing.

## Tests

```bash
python3 -m unittest discover tests
```

Covers entry-window/threshold logic, fee math against Kalshi's table, ride
sizing, settlement, and recorder-loop error handling. No network access.
