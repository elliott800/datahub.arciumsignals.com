"""Options EOD backfill for the Massive source's options.eod recordings (one hook per underlying).

Massive's free plans allow 5 requests a minute, so each run of a ticker's hook spends a small budget and picks up
where the last run stopped:
  1. stock     the underlying's daily bars (2 years once, then the last week), kept in wh_massive_eod_stock
  2. listings  the option contracts that existed, quarter by quarter, strikes within the quarter's
               low x 0.85 .. high x 1.15 -> wh_massive_eod_contracts (the current quarters are re-listed daily)
  3. bars      each contract's daily bars, near the money first: tier 0 = a strike that was the nearest listed
               strike to some close in the 35 days before its expiry; then tiers 1, 2, ... = that many strikes
               further out. Contracts still trading are fetched again each day until they expire.
The bars themselves are the hook's output, stored by the hub like every recording (options/massive_eod/<ticker>).
Progress lives in the hub database: wh_massive_eod_stock, wh_massive_eod_contracts, wh_massive_eod_listings.

    python hub_services/scanners/options_eod_backfill.py status
"""
from __future__ import annotations

import json
import os
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from bisect import bisect_left
from datetime import date, datetime, timedelta

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
from hub_services.common import pg  # noqa: E402

BASE = 'https://api.massive.com'
SPACING = 0.25                       # paid Options plans: no call limit; stay polite
HISTORY_DAYS = 730
WINDOW_DAYS = 35

SCHEMA = """
CREATE TABLE IF NOT EXISTS wh_massive_eod_stock (
  ticker text NOT NULL, day date NOT NULL, low double precision, high double precision, close double precision,
  PRIMARY KEY (ticker, day));
CREATE TABLE IF NOT EXISTS wh_massive_eod_listings (
  underlying text NOT NULL, quarter text NOT NULL, listed_on date NOT NULL, PRIMARY KEY (underlying, quarter));
CREATE TABLE IF NOT EXISTS wh_massive_eod_contracts (
  contract text PRIMARY KEY, underlying text NOT NULL, expiry date NOT NULL, side text NOT NULL,
  strike double precision NOT NULL, tier integer, fetched_on date, n_bars integer);
CREATE INDEX IF NOT EXISTS wh_massive_eod_contracts_queue ON wh_massive_eod_contracts (underlying, tier, fetched_on);
"""
_schema_ready = False
_LOCK = threading.Lock()             # one pace for every Massive hook in this process
_LAST = [0.0]


def ensure_schema() -> None:
    global _schema_ready
    if not _schema_ready:
        with pg.conn() as c:
            c.execute(SCHEMA)
        _schema_ready = True


class Api:
    def __init__(self, key: str, max_calls: int | None = None) -> None:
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
        for _ in range(5):
            self._pace()
            self.calls += 1
            try:
                with urllib.request.urlopen(urllib.request.Request(url, headers={'Accept': 'application/json'}),
                                            timeout=60) as r:
                    return json.loads(r.read())
            except urllib.error.HTTPError as e:
                if e.code == 429 or e.code >= 500:
                    time.sleep(60 if e.code == 429 else 30)
                    continue
                raise RuntimeError(f'HTTP {e.code} from {url.split("?")[0]}') from None
            except (urllib.error.URLError, TimeoutError):
                time.sleep(30)
        raise RuntimeError(f'gave up on {url.split("?")[0]}')

    def pages(self, url: str, params: dict | None = None) -> list[dict]:
        got = self.get(url, params)
        out = list(got.get('results') or [])
        while got.get('next_url'):
            got = self.get(got['next_url'])
            out += got.get('results') or []
        return out


def ny_day(ms: int) -> date:
    from zoneinfo import ZoneInfo
    return datetime.fromtimestamp(ms / 1000, ZoneInfo('America/New_York')).date()


def day_bars(api: Api, ticker: str, start: date, end: date) -> list[dict]:
    return api.pages(f'{BASE}/v2/aggs/ticker/{urllib.parse.quote(ticker)}/range/1/day/{start}/{end}',
                     {'adjusted': 'true', 'sort': 'asc', 'limit': 50000})


def quarters(today: date) -> list[tuple[str, date, date]]:
    start = today - timedelta(days=HISTORY_DAYS)
    q = date(start.year, 3 * ((start.month - 1) // 3) + 1, 1)
    out = []
    while q <= today + timedelta(days=60):
        nq = date(q.year + (q.month + 2) // 12, (q.month + 2) % 12 + 1, 1)
        out.append((f'{q.year}Q{(q.month - 1) // 3 + 1}', q, nq - timedelta(days=1)))
        q = nq
    return out


def tiers(strikes_by_exp: dict, closes: list[tuple[date, float]]) -> dict[str, int]:
    """contract -> how many listed strikes it sits from the strikes nearest to a close in its window (pure)."""
    out = {}
    for expiry, items in strikes_by_exp.items():
        strikes = sorted({s for s, _ in items})
        win = [cl for d, cl in closes if expiry - timedelta(days=WINDOW_DAYS) <= d <= expiry and cl]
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
            out[contract] = 0 if lo <= k <= hi else (lo - k if k < lo else k - hi)
    return out


def work_ticker(api: Api, t: str, today: date) -> dict[str, list[dict]]:
    """One run of a ticker's options.eod hook. Returns {contract: [day bars]} fetched this run."""
    ensure_schema()
    with pg.conn() as c:
        have = c.execute('SELECT max(day) AS d FROM wh_massive_eod_stock WHERE ticker=%s', (t,)).fetchone()['d']
    rows = day_bars(api, t, (have - timedelta(days=7)) if have else today - timedelta(days=HISTORY_DAYS), today)
    with pg.conn() as c:
        with c.cursor() as cur:
            cur.executemany("""INSERT INTO wh_massive_eod_stock VALUES (%s,%s,%s,%s,%s) ON CONFLICT (ticker, day)
                DO UPDATE SET low=EXCLUDED.low, high=EXCLUDED.high, close=EXCLUDED.close""",
                            [(t, ny_day(b['t']), b.get('l'), b.get('h'), b.get('c')) for b in rows])
        stock = c.execute('SELECT day, low, high, close FROM wh_massive_eod_stock WHERE ticker=%s ORDER BY day',
                          (t,)).fetchall()
        listed = {r['quarter']: r['listed_on'] for r in
                  c.execute('SELECT quarter, listed_on FROM wh_massive_eod_listings WHERE underlying=%s', (t,))}
    if not stock:
        return {}

    for name, q0, q1 in quarters(today):
        if api.spent():
            break
        current = q1 >= today
        if name in listed and (not current or listed[name] >= today):
            continue
        near = [r for r in stock if q0 - timedelta(days=WINDOW_DAYS) <= r['day'] <= q1] or stock[-WINDOW_DAYS:]
        lo, hi = min(r['low'] for r in near) * 0.85, max(r['high'] for r in near) * 1.15
        params = {'underlying_ticker': t, 'expiration_date.gte': q0.isoformat(), 'expiration_date.lte': q1.isoformat(),
                  'strike_price.gte': round(lo, 2), 'strike_price.lte': round(hi, 2), 'limit': 1000}
        found = []
        for expired in ('true', 'false'):
            found += api.pages(f'{BASE}/v3/reference/options/contracts', dict(params, expired=expired))
        with pg.conn() as c:
            with c.cursor() as cur:
                cur.executemany("""INSERT INTO wh_massive_eod_contracts (contract, underlying, expiry, side, strike)
                    VALUES (%s,%s,%s,%s,%s) ON CONFLICT (contract) DO NOTHING""",
                                [(r['ticker'], t, r['expiration_date'], r['contract_type'][0].upper(),
                                  float(r['strike_price'])) for r in found])
            c.execute("""INSERT INTO wh_massive_eod_listings VALUES (%s,%s,%s) ON CONFLICT (underlying, quarter)
                DO UPDATE SET listed_on=EXCLUDED.listed_on""", (t, name, today))

    with pg.conn() as c:
        by_exp: dict = {}
        for r in c.execute('SELECT contract, expiry, strike FROM wh_massive_eod_contracts WHERE underlying=%s', (t,)):
            by_exp.setdefault(r['expiry'], []).append((r['strike'], r['contract']))
        tier = tiers(by_exp, [(r['day'], r['close']) for r in stock])
        with c.cursor() as cur:
            cur.executemany('UPDATE wh_massive_eod_contracts SET tier=%s WHERE contract=%s',
                            [(v, k) for k, v in tier.items()])

    got: dict[str, list[dict]] = {}
    while not api.spent():
        with pg.conn() as c:
            row = c.execute("""SELECT contract, expiry FROM wh_massive_eod_contracts
                WHERE underlying=%s AND tier IS NOT NULL AND contract <> ALL(%s)
                  AND (fetched_on IS NULL OR (fetched_on < expiry AND fetched_on < %s))
                ORDER BY tier, expiry DESC LIMIT 1""", (t, list(got), today)).fetchone()
        if not row:
            break
        e = row['expiry']
        bars = day_bars(api, row['contract'], max(e - timedelta(days=400), today - timedelta(days=HISTORY_DAYS)),
                        min(e, today))
        with pg.conn() as c:
            c.execute('UPDATE wh_massive_eod_contracts SET fetched_on=%s, n_bars=%s WHERE contract=%s',
                      (today, len(bars), row['contract']))
        got[row['contract']] = bars
    return got


def cmd_status() -> int:
    ensure_schema()
    with pg.conn() as c:
        one = lambda q: list(c.execute(q).fetchone().values())[0]
        print(f'stocks:    {one("SELECT count(DISTINCT ticker) FROM wh_massive_eod_stock")} underlyings')
        print(f'listings:  {one("SELECT count(*) FROM wh_massive_eod_listings")} ticker-quarters, '
              f'{one("SELECT count(*) FROM wh_massive_eod_contracts")} contracts known')
        print('bars by tier (fetched / known):')
        for r in c.execute("""SELECT tier, count(*) AS n, count(fetched_on) AS f FROM wh_massive_eod_contracts
                              WHERE tier IS NOT NULL GROUP BY tier ORDER BY tier LIMIT 6"""):
            print(f'  tier {r["tier"]}: {r["f"]:>7} / {r["n"]}')
    return 0


if __name__ == '__main__':
    raise SystemExit(cmd_status() if sys.argv[1:2] in ([], ['status']) else print(__doc__) or 2)
