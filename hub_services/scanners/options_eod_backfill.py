"""Options EOD backfill: 2 years of daily bars for the Dow 30 and Nasdaq-100 option chains, from Massive.

Massive's free plans allow 5 requests a minute, so this works down a priority queue and keeps going:
  1. stocks    daily bars for every underlying (one call each)
  2. contracts the option contracts that existed, quarter by quarter, strikes within the quarter's
               low x 0.85 .. high x 1.15 (one call per page of 1000)
  3. bars      each contract's daily bars, near the money first: tier 0 = a strike that was the nearest listed
               strike to some close in the 35 days before its expiry; then tiers 1, 2, ... = that many strikes
               further out. PRIORITY tickers go first within each tier.
Each contract is fetched once; contracts still trading are fetched again when they expire.

    python hub_services/scanners/options_eod_backfill.py run [--minutes N]    work the queue (Ctrl-C safe)
    python hub_services/scanners/options_eod_backfill.py status               progress

Credentials: the 'massive' connection's key. Data: $OPTIONS_EOD_DB (default persist/options_eod/eod.sqlite beside the hub checkout).
"""
from __future__ import annotations

import argparse
import json
import os
import sqlite3
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from bisect import bisect_left
from datetime import date, datetime, timedelta, timezone

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

BASE = 'https://api.massive.com'
SPACING = 12.5                       # seconds between calls: 5 a minute
HISTORY_DAYS = 730
WINDOW_DAYS = 35                     # tier 0: nearest strike to a close within this many days before expiry

DOW30 = ('AAPL AMGN AMZN AXP BA CAT CRM CSCO CVX DIS GS HD HON IBM JNJ JPM KO MCD MMM MRK MSFT NKE NVDA PG SHW '
         'TRV UNH V VZ WMT').split()
NASDAQ100 = ('AAPL ABNB ADBE ADI ADP ADSK AEP AMAT AMD AMGN AMZN APP ARM ASML AVGO AXON AZN BIIB BKNG BKR CCEP '
             'CDNS CDW CEG CHTR CMCSA COST CPRT CRWD CSCO CSGP CSX CTAS CTSH DASH DDOG DXCM EA EXC FANG FAST FTNT '
             'GEHC GFS GILD GOOG GOOGL HON IDXX INTC INTU ISRG KDP KHC KLAC LIN LRCX LULU MAR MCHP MDLZ MELI META '
             'MNST MRVL MSFT MSTR MU NFLX NVDA NXPI ODFL ON ORLY PANW PAYX PCAR PDD PEP PLTR PYPL QCOM REGN ROP ROST '
             'SBUX SHOP SNPS TEAM TMUS TRI TSLA TTD TTWO TXN VRSK VRTX WBD WDAY XEL ZS').split()
PRIORITY = ('MU NVDA META AAPL TSLA AMD MSFT INTC AMZN GOOGL AVGO GOOG MRVL PLTR MSTR LRCX NFLX ASML WMT QCOM CRWD '
            'COST PANW TXN CSCO KLAC APP ADI SHOP ARM PEP BKNG AMGN MELI INTU ADBE SNPS AMAT').split()
UNIVERSE = list(dict.fromkeys(PRIORITY + DOW30 + NASDAQ100))


def db_path() -> str:
    app = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))      # the hub checkout
    return os.environ.get('OPTIONS_EOD_DB') or os.path.join(os.path.dirname(app), 'persist', 'options_eod',
                                                             'eod.sqlite')


def db() -> sqlite3.Connection:
    p = db_path()
    os.makedirs(os.path.dirname(p), exist_ok=True)
    c = sqlite3.connect(p, timeout=60)
    c.executescript("""
    PRAGMA journal_mode=WAL;
    CREATE TABLE IF NOT EXISTS stock_bars (ticker TEXT, day TEXT, open REAL, high REAL, low REAL, close REAL,
        volume REAL, PRIMARY KEY (ticker, day));
    CREATE TABLE IF NOT EXISTS stock_done (ticker TEXT PRIMARY KEY, fetched_at TEXT);
    CREATE TABLE IF NOT EXISTS contracts (contract TEXT PRIMARY KEY, underlying TEXT, expiry TEXT, side TEXT,
        strike REAL, tier INTEGER, fetched_at TEXT, n_bars INTEGER);
    CREATE INDEX IF NOT EXISTS contracts_queue ON contracts (fetched_at, tier, underlying);
    CREATE TABLE IF NOT EXISTS listing_done (underlying TEXT, quarter TEXT, PRIMARY KEY (underlying, quarter));
    CREATE TABLE IF NOT EXISTS option_bars (contract TEXT, day TEXT, open REAL, high REAL, low REAL, close REAL,
        volume REAL, vwap REAL, trades REAL, PRIMARY KEY (contract, day));
    """)
    return c


_LOCK = threading.Lock()             # one pace for every thread in this process (the hub runs 3 Massive hooks at once)
_LAST = [0.0]


class Api:
    def __init__(self, key: str | None = None, max_calls: int | None = None) -> None:
        if key is None:
            from hub_services.common import paths, pg
            with pg.conn() as c:
                row = c.execute("SELECT credentials_ref FROM wh_connections WHERE connection_name = 'massive'"
                                ).fetchone()
            if not row:
                raise SystemExit("no 'massive' connection in the hub")
            key = paths.resolve_ref(row['credentials_ref'])['api_key']
        self.key = key
        self.calls = 0
        self.max_calls = max_calls

    def spent(self) -> bool:
        return self.max_calls is not None and self.calls >= self.max_calls

    def _pace(self) -> None:
        with _LOCK:
            time.sleep(max(0.0, _LAST[0] + SPACING - time.monotonic()))
            _LAST[0] = time.monotonic()

    def get(self, url: str, params: dict | None = None) -> dict:
        q = dict(params or {}, apiKey=self.key)
        url = f"{url}{'&' if '?' in url else '?'}{urllib.parse.urlencode(q)}"
        for attempt in range(5):
            self._pace()
            self.calls += 1
            try:
                with urllib.request.urlopen(urllib.request.Request(url, headers={'Accept': 'application/json'}),
                                            timeout=60) as r:
                    return json.loads(r.read())
            except urllib.error.HTTPError as e:
                if e.code == 429:
                    time.sleep(60)
                    continue
                if e.code >= 500:
                    time.sleep(30)
                    continue
                raise RuntimeError(f'HTTP {e.code} from {url.split("?")[0]}') from None
            except (urllib.error.URLError, TimeoutError):
                time.sleep(30)
        raise RuntimeError(f'gave up on {url.split("?")[0]}')

    def pages(self, url: str, params: dict) -> list[dict]:
        out: list[dict] = []
        got = self.get(url, params)
        out += got.get('results') or []
        while got.get('next_url'):
            got = self.get(got['next_url'])
            out += got.get('results') or []
        return out


def log(msg: str) -> None:
    print(f'{datetime.now(timezone.utc):%Y-%m-%d %H:%M:%S} {msg}', flush=True)


def ny_day(ms: int) -> str:
    from zoneinfo import ZoneInfo
    return datetime.fromtimestamp(ms / 1000, ZoneInfo('America/New_York')).date().isoformat()


def bars(api: Api, ticker: str, start: date, end: date) -> list[dict]:
    return api.pages(f'{BASE}/v2/aggs/ticker/{urllib.parse.quote(ticker)}/range/1/day/{start}/{end}',
                     {'adjusted': 'true', 'sort': 'asc', 'limit': 50000})


def step_stocks(c, api, today, deadline) -> bool:
    done = {r[0] for r in c.execute('SELECT ticker FROM stock_done')}
    for t in UNIVERSE:
        if t in done:
            continue
        if time.monotonic() > deadline:
            return False
        rows = bars(api, t, today - timedelta(days=HISTORY_DAYS), today)
        c.executemany('INSERT OR REPLACE INTO stock_bars VALUES (?,?,?,?,?,?,?)',
                      [(t, ny_day(b['t']), b.get('o'), b.get('h'), b.get('l'), b.get('c'), b.get('v')) for b in rows])
        c.execute('INSERT OR REPLACE INTO stock_done VALUES (?,?)', (t, datetime.now(timezone.utc).isoformat()))
        c.commit()
        log(f'stock {t}: {len(rows)} days')
    return True


def quarters(today: date) -> list[tuple[str, date, date]]:
    start = today - timedelta(days=HISTORY_DAYS)
    q = date(start.year, 3 * ((start.month - 1) // 3) + 1, 1)
    out = []
    while q <= today + timedelta(days=60):
        nq = date(q.year + (q.month + 2) // 12, (q.month + 2) % 12 + 1, 1)
        out.append((f'{q.year}Q{(q.month - 1) // 3 + 1}', q, nq - timedelta(days=1)))
        q = nq
    return out


def step_listings(c, api, today, deadline) -> bool:
    done = set(c.execute('SELECT underlying, quarter FROM listing_done'))
    for t in UNIVERSE:
        closes = c.execute('SELECT day, low, high FROM stock_bars WHERE ticker=? ORDER BY day', (t,)).fetchall()
        if not closes:
            continue
        for name, q0, q1 in quarters(today):
            if (t, name) in done:
                continue
            if time.monotonic() > deadline:
                return False
            near = [r for r in closes if (q0 - timedelta(days=WINDOW_DAYS)).isoformat() <= r[0] <= q1.isoformat()]
            near = near or closes[-WINDOW_DAYS:]
            lo, hi = min(r[1] for r in near) * 0.85, max(r[2] for r in near) * 1.15
            params = {'underlying_ticker': t, 'expiration_date.gte': q0.isoformat(),
                      'expiration_date.lte': q1.isoformat(), 'strike_price.gte': round(lo, 2),
                      'strike_price.lte': round(hi, 2), 'limit': 1000}
            found = []
            for expired in ('true', 'false'):
                found += api.pages(f'{BASE}/v3/reference/options/contracts', dict(params, expired=expired))
            c.executemany('INSERT OR IGNORE INTO contracts (contract, underlying, expiry, side, strike) '
                          'VALUES (?,?,?,?,?)',
                          [(r['ticker'], t, r['expiration_date'], r['contract_type'][0].upper(),
                            float(r['strike_price'])) for r in found])
            c.execute('INSERT OR REPLACE INTO listing_done VALUES (?,?)', (t, name))
            c.commit()
            assign_tiers(c, t)
            log(f'contracts {t} {name}: {len(found)}')
    return True


def assign_tiers(c, t: str) -> None:
    """tier = how many listed strikes this contract sits from the nearest-to-close strike in its window."""
    closes = c.execute('SELECT day, close FROM stock_bars WHERE ticker=? ORDER BY day', (t,)).fetchall()
    by_exp: dict[str, list] = {}
    for contract, expiry, strike in c.execute('SELECT contract, expiry, strike FROM contracts WHERE underlying=?',
                                              (t,)):
        by_exp.setdefault(expiry, []).append((strike, contract))
    updates = []
    for expiry, items in by_exp.items():
        strikes = sorted({s for s, _ in items})
        e = date.fromisoformat(expiry)
        win = [cl for d, cl in closes if (e - timedelta(days=WINDOW_DAYS)).isoformat() <= d <= expiry and cl]
        if not win:
            continue
        atm = set()
        for cl in win:
            i = bisect_left(strikes, cl)
            cands = [strikes[j] for j in (i - 1, i) if 0 <= j < len(strikes)]
            atm.add(strikes.index(min(cands, key=lambda s: abs(s - cl))))
        lo, hi = min(atm), max(atm)
        for s, contract in items:
            k = strikes.index(s)
            updates.append((0 if lo <= k <= hi else (lo - k if k < lo else k - hi), contract))
    c.executemany('UPDATE contracts SET tier=? WHERE contract=?', updates)
    c.commit()


def step_bars(c, api, today, deadline) -> bool:
    rank = {t: i for i, t in enumerate(UNIVERSE)}
    while time.monotonic() < deadline:
        rows = c.execute("""SELECT contract, underlying, expiry FROM contracts
            WHERE tier IS NOT NULL AND (fetched_at IS NULL OR (fetched_at < expiry AND expiry < ?))
            ORDER BY tier LIMIT 400""", (today.isoformat(),)).fetchall()
        if not rows:
            return True
        tier_rows = sorted(rows, key=lambda r: rank.get(r[1], 999))
        for contract, und, expiry in tier_rows[:40]:
            if time.monotonic() > deadline:
                return False
            e = date.fromisoformat(expiry)
            got = bars(api, contract, max(e - timedelta(days=400), today - timedelta(days=HISTORY_DAYS)),
                       min(e, today))
            c.executemany('INSERT OR REPLACE INTO option_bars VALUES (?,?,?,?,?,?,?,?,?)',
                          [(contract, ny_day(b['t']), b.get('o'), b.get('h'), b.get('l'), b.get('c'), b.get('v'),
                            b.get('vw'), b.get('n')) for b in got])
            c.execute('UPDATE contracts SET fetched_at=?, n_bars=? WHERE contract=?',
                      (today.isoformat(), len(got), contract))
            c.commit()
    return False


def work_ticker(c, api: Api, t: str, today: date) -> dict:
    """Stock bars, listings, then bars for one underlying until api's call budget is spent.
    Returns {contract: [bar rows]} fetched this run."""
    got: dict = {}
    if not c.execute('SELECT 1 FROM stock_done WHERE ticker=?', (t,)).fetchone():
        rows = bars(api, t, today - timedelta(days=HISTORY_DAYS), today)
        c.executemany('INSERT OR REPLACE INTO stock_bars VALUES (?,?,?,?,?,?,?)',
                      [(t, ny_day(b['t']), b.get('o'), b.get('h'), b.get('l'), b.get('c'), b.get('v')) for b in rows])
        c.execute('INSERT OR REPLACE INTO stock_done VALUES (?,?)', (t, datetime.now(timezone.utc).isoformat()))
        c.commit()
    else:   # top up the last few days
        rows = bars(api, t, today - timedelta(days=7), today)
        c.executemany('INSERT OR REPLACE INTO stock_bars VALUES (?,?,?,?,?,?,?)',
                      [(t, ny_day(b['t']), b.get('o'), b.get('h'), b.get('l'), b.get('c'), b.get('v')) for b in rows])
        c.commit()
    closes = c.execute('SELECT day, low, high FROM stock_bars WHERE ticker=? ORDER BY day', (t,)).fetchall()
    if not closes:
        return got
    done = {q for (q,) in c.execute('SELECT quarter FROM listing_done WHERE underlying=?', (t,))}
    current = {name for name, q0, q1 in quarters(today) if q1 >= today}
    for name, q0, q1 in quarters(today):
        if (name in done and name not in current) or api.spent():
            continue
        near = [r for r in closes if (q0 - timedelta(days=WINDOW_DAYS)).isoformat() <= r[0] <= q1.isoformat()]
        near = near or closes[-WINDOW_DAYS:]
        lo, hi = min(r[1] for r in near) * 0.85, max(r[2] for r in near) * 1.15
        params = {'underlying_ticker': t, 'expiration_date.gte': q0.isoformat(), 'expiration_date.lte': q1.isoformat(),
                  'strike_price.gte': round(lo, 2), 'strike_price.lte': round(hi, 2), 'limit': 1000}
        found = []
        for expired in ('true', 'false'):
            found += api.pages(f'{BASE}/v3/reference/options/contracts', dict(params, expired=expired))
        c.executemany('INSERT OR IGNORE INTO contracts (contract, underlying, expiry, side, strike) VALUES (?,?,?,?,?)',
                      [(r['ticker'], t, r['expiration_date'], r['contract_type'][0].upper(), float(r['strike_price']))
                       for r in found])
        c.execute('INSERT OR REPLACE INTO listing_done VALUES (?,?)', (t, name))
        c.commit()
    assign_tiers(c, t)
    while not api.spent():
        row = c.execute("""SELECT contract, expiry FROM contracts WHERE underlying=? AND tier IS NOT NULL
            AND (fetched_at IS NULL OR (fetched_at < expiry AND (expiry < ? OR fetched_at < ?)))
            ORDER BY tier, expiry DESC LIMIT 1""", (t, today.isoformat(), today.isoformat())).fetchone()
        if not row:
            break
        contract, expiry = row
        e = date.fromisoformat(expiry)
        rows = bars(api, contract, max(e - timedelta(days=400), today - timedelta(days=HISTORY_DAYS)), min(e, today))
        c.executemany('INSERT OR REPLACE INTO option_bars VALUES (?,?,?,?,?,?,?,?,?)',
                      [(contract, ny_day(b['t']), b.get('o'), b.get('h'), b.get('l'), b.get('c'), b.get('v'),
                        b.get('vw'), b.get('n')) for b in rows])
        c.execute('UPDATE contracts SET fetched_at=?, n_bars=? WHERE contract=?', (today.isoformat(), len(rows), contract))
        c.commit()
        got[contract] = rows
    return got


def cmd_run(minutes: float | None) -> int:
    c, api = db(), Api()
    deadline = time.monotonic() + (minutes * 60 if minutes else 10 ** 9)
    today = date.today()
    log(f'backfill start: {len(UNIVERSE)} underlyings -> {db_path()}')
    try:
        if step_stocks(c, api, today, deadline) and step_listings(c, api, today, deadline):
            step_bars(c, api, today, deadline)
    except KeyboardInterrupt:
        pass
    log(f'backfill stop: {api.calls} calls')
    return 0


def cmd_status() -> int:
    c = db()
    one = lambda q, *a: c.execute(q, a).fetchone()[0]
    print(f'db: {db_path()}')
    print(f'stocks:    {one("SELECT count(*) FROM stock_done")}/{len(UNIVERSE)} underlyings')
    print(f'listings:  {one("SELECT count(*) FROM listing_done")} ticker-quarters, '
          f'{one("SELECT count(*) FROM contracts")} contracts known')
    print('bars by tier (fetched / known):')
    for tier, n, f in c.execute("""SELECT tier, count(*), sum(fetched_at IS NOT NULL) FROM contracts
                                   WHERE tier IS NOT NULL GROUP BY tier ORDER BY tier LIMIT 6"""):
        print(f'  tier {tier}: {f or 0:>7} / {n}')
    print(f'option bars: {one("SELECT count(*) FROM option_bars")} rows')
    return 0


def main() -> int:
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest='cmd', required=True)
    r = sub.add_parser('run')
    r.add_argument('--minutes', type=float)
    sub.add_parser('status')
    a = ap.parse_args()
    return cmd_run(a.minutes) if a.cmd == 'run' else cmd_status()


if __name__ == '__main__':
    raise SystemExit(main())
