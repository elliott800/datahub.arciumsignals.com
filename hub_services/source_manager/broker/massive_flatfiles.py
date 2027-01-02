"""Massive Flat Files (paid Options plans): one gzipped CSV per trading day with the day bar of every US option
contract that traded, read from Massive's S3 endpoint with stdlib SigV4 (no boto3).

credentials (in the 'massive' connection): {"api_key": ..., "s3_access_key": ..., "s3_secret_key": ...}

Files: s3://flatfiles/us_options_opra/day_aggs_v1/<YYYY>/<MM>/<YYYY-MM-DD>.csv.gz
       columns: ticker, volume, open, close, high, low, window_start (ns), transactions
Posted by about 11:00 ET the next trading day.
"""
from __future__ import annotations

import csv
import gzip
import hashlib
import hmac
import io
import re
import urllib.error
import urllib.request
from datetime import date, datetime, timezone

ENDPOINT = 'files.massive.com'
BUCKET = 'flatfiles'
REGION = 'us-east-1'
DAY_KEY = 'us_options_opra/day_aggs_v1/{y}/{m:02d}/{d}.csv.gz'
OCC = re.compile(r'^O:([A-Z.]+?)(\d{6})([CP])(\d{8})$')


def _sign(key: bytes, msg: str) -> bytes:
    return hmac.new(key, msg.encode(), hashlib.sha256).digest()


def s3_get(access: str, secret: str, key: str) -> bytes | None:
    """GET one object; None when it doesn't exist (no file for a holiday, or not posted yet)."""
    now = datetime.now(timezone.utc)
    amz, stamp = now.strftime('%Y%m%dT%H%M%SZ'), now.strftime('%Y%m%d')
    path = f'/{BUCKET}/{key}'
    empty = hashlib.sha256(b'').hexdigest()
    headers = f'host:{ENDPOINT}\nx-amz-content-sha256:{empty}\nx-amz-date:{amz}\n'
    signed = 'host;x-amz-content-sha256;x-amz-date'
    canonical = f'GET\n{path}\n\n{headers}\n{signed}\n{empty}'
    scope = f'{stamp}/{REGION}/s3/aws4_request'
    to_sign = f'AWS4-HMAC-SHA256\n{amz}\n{scope}\n{hashlib.sha256(canonical.encode()).hexdigest()}'
    k = _sign(_sign(_sign(_sign(('AWS4' + secret).encode(), stamp), REGION), 's3'), 'aws4_request')
    sig = hmac.new(k, to_sign.encode(), hashlib.sha256).hexdigest()
    req = urllib.request.Request(f'https://{ENDPOINT}{path}', headers={
        'x-amz-date': amz, 'x-amz-content-sha256': empty,
        'Authorization': f'AWS4-HMAC-SHA256 Credential={access}/{scope}, SignedHeaders={signed}, Signature={sig}'})
    try:
        with urllib.request.urlopen(req, timeout=300) as r:
            return r.read()
    except urllib.error.HTTPError as e:
        if e.code in (403, 404):
            body = e.read()[:300]
            if e.code == 404 or b'NoSuchKey' in body:
                return None
            raise RuntimeError(f'Flat Files refused {key}: HTTP {e.code} (check the S3 keys and the plan)') from None
        raise RuntimeError(f'Flat Files HTTP {e.code} for {key}') from None


def parse_contract(ticker: str):
    """'O:NVDA270115C00180000' -> ('NVDA', date(2027,1,15), 'C', 180.0), or None (pure)."""
    m = OCC.match(ticker)
    if not m:
        return None
    und, ymd, side, strike = m.groups()
    return und, date(2000 + int(ymd[:2]), int(ymd[2:4]), int(ymd[4:])), side, int(strike) / 1000


def day_rows(raw: bytes, day: date, underlyings: set[str]):
    """The rows of one day's file for these underlyings, ready for wh_massive_options_eod (pure)."""
    text = io.TextIOWrapper(gzip.GzipFile(fileobj=io.BytesIO(raw)), encoding='utf-8')
    for r in csv.DictReader(text):
        p = parse_contract(r['ticker'])
        if not p or p[0] not in underlyings:
            continue
        und, expiry, side, strike = p
        yield (und, expiry, side, strike, day, float(r['open']), float(r['high']), float(r['low']),
               float(r['close']), float(r['volume']), int(float(r.get('transactions') or 0)))


def day_key(d: date) -> str:
    return DAY_KEY.format(y=d.year, m=d.month, d=d.isoformat())


# ── the loader behind the 'options.flatfiles' recording ──────────────────────
HISTORY_DAYS = 730
DAYS_PER_RUN = 15                 # files per run (each run commits day by day, so a stop loses nothing)
# Watched names that are in neither the DIA nor QQQ list (the straddle scanner's universe).
EXTRA = ('SPCX SNDK LITE STX NBIS MRNA WDC CRWV RKLB ALAB MPWR TER').split()
# Index option roots (VIX monthlies and VIXW weeklies). Recorded for options only: an index has no stock bars.
INDEX_ROOTS = ('VIX', 'VIXW')
SCHEMA = """
CREATE TABLE IF NOT EXISTS wh_massive_options_eod (
  underlying text NOT NULL, expiry date NOT NULL, side "char" NOT NULL, strike real NOT NULL, day date NOT NULL,
  open real, high real, low real, close real, volume real, trades integer,
  PRIMARY KEY (underlying, day, expiry, side, strike));
CREATE TABLE IF NOT EXISTS wh_massive_options_days (
  day date PRIMARY KEY, rows integer NOT NULL, underlyings integer NOT NULL, loaded_at timestamptz NOT NULL DEFAULT now());
"""


def watched(c) -> set[str]:
    """Every name the hub watches: the DIA, QQQ and liquid-options lists, the tracked ETFs, the Options tracker's own
    symbols (e.g. IBB in 'Options: ALL ETFS'), and EXTRA."""
    names = {r['member'].upper() for r in c.execute(
        "SELECT member FROM wh_list_members WHERE (list_name IN ('DIA','QQQ','liquid-options-top-100') "
        "OR list_name LIKE 'Options: %') AND member_type='symbol'")}
    names |= {r['t'].upper() for r in c.execute(
        "SELECT DISTINCT params->>'instrument' AS t FROM wh_hooks WHERE key='etfs.candles' AND enabled "
        "AND params->>'instrument' IS NOT NULL")}
    return names | set(EXTRA) | set(INDEX_ROOTS)


def stock_bars(api_key: str, unds: set[str], today: date, log=print) -> None:
    """Daily bars of every watched underlying into wh_massive_eod_stock (2 years once, then the last week)."""
    from datetime import timedelta
    from hub_services.common import pg
    from hub_services.scanners import options_eod_backfill as eod
    eod.ensure_schema()
    with pg.conn() as c:
        c.execute('ALTER TABLE wh_massive_eod_stock ADD COLUMN IF NOT EXISTS open double precision')
        c.execute('ALTER TABLE wh_massive_eod_stock ADD COLUMN IF NOT EXISTS volume double precision')
        last = {r['ticker']: r['d'] for r in c.execute(
            'SELECT ticker, max(day) AS d FROM wh_massive_eod_stock GROUP BY ticker')}
    api = eod.Api(api_key)
    for t in sorted(unds - set(INDEX_ROOTS)):
        have = last.get(t)
        if have and (today - have).days <= 1:
            continue
        try:
            rows = eod.day_bars(api, t, (have - timedelta(days=7)) if have else today - timedelta(days=HISTORY_DAYS),
                                today)
        except RuntimeError as exc:
            log(f'massive stock {t}: {exc}')
            continue
        with pg.conn() as c:
            with c.cursor() as cur:
                cur.executemany("""INSERT INTO wh_massive_eod_stock (ticker, day, open, high, low, close, volume)
                    VALUES (%s,%s,%s,%s,%s,%s,%s) ON CONFLICT (ticker, day) DO UPDATE SET open=EXCLUDED.open,
                    high=EXCLUDED.high, low=EXCLUDED.low, close=EXCLUDED.close, volume=EXCLUDED.volume""",
                                [(t, eod.ny_day(b['t']), b.get('o'), b.get('h'), b.get('l'), b.get('c'), b.get('v'))
                                 for b in rows])


def load_days(creds: dict, today: date, log=print) -> int:
    """Load the missing trading days, oldest first, at most DAYS_PER_RUN. Returns rows written."""
    from datetime import timedelta
    from hub_services.common import pg
    access, secret = creds.get('s3_access_key'), creds.get('s3_secret_key')
    if not access or not secret:
        raise ValueError("the massive connection's credentials need s3_access_key and s3_secret_key (Flat Files)")
    with pg.conn() as c:
        c.execute(SCHEMA)
        unds = watched(c)
        done = {r['day'] for r in c.execute('SELECT day FROM wh_massive_options_days')}
    if creds.get('api_key'):
        stock_bars(creds['api_key'], unds, today, log)
    todo = [today - timedelta(days=i) for i in range(HISTORY_DAYS, 0, -1)]
    todo = [d for d in todo if d.weekday() < 5 and d not in done][:DAYS_PER_RUN]
    total = 0
    for d in todo:
        raw = s3_get(access, secret, day_key(d))
        if raw is None:
            if (today - d).days > 4:          # a holiday: never posted
                with pg.conn() as c:
                    c.execute('INSERT INTO wh_massive_options_days (day, rows, underlyings) VALUES (%s,0,0) '
                              'ON CONFLICT DO NOTHING', (d,))
            continue
        rows = list(day_rows(raw, d, unds))
        with pg.conn() as c:
            c.execute('DELETE FROM wh_massive_options_eod WHERE day=%s', (d,))
            with c.cursor() as cur:
                with cur.copy('COPY wh_massive_options_eod (underlying, expiry, side, strike, day, open, high, low, '
                              'close, volume, trades) FROM STDIN') as cp:
                    for r in rows:
                        cp.write_row(r)
            c.execute('INSERT INTO wh_massive_options_days (day, rows, underlyings) VALUES (%s,%s,%s) '
                      'ON CONFLICT (day) DO UPDATE SET rows=EXCLUDED.rows, underlyings=EXCLUDED.underlyings, '
                      'loaded_at=now()', (d, len(rows), len({r[0] for r in rows})))
        total += len(rows)
        log(f'massive flat files {d}: {len(rows)} contracts, {len({r[0] for r in rows})} underlyings')
    return total


def backfill(creds: dict, symbols: set[str], log=print) -> int:
    """Add names to days already loaded: re-read every loaded day's file for just these underlyings (their rows are
    replaced), then their daily stock bars. For a name added after the 2-year load. Returns option rows written."""
    from hub_services.common import pg
    symbols = {s.upper() for s in symbols}
    access, secret = creds.get('s3_access_key'), creds.get('s3_secret_key')
    if not access or not secret:
        raise ValueError("the massive connection's credentials need s3_access_key and s3_secret_key (Flat Files)")
    with pg.conn() as c:
        days = [r['day'] for r in c.execute('SELECT day FROM wh_massive_options_days WHERE rows > 0 ORDER BY day')]
    total = 0
    for i, d in enumerate(days):
        try:
            raw = s3_get(access, secret, day_key(d))
        except RuntimeError as exc:         # the plan's 2-year window rolls forward: the oldest days drop out
            log(f'backfill {d}: {exc}')
            continue
        if raw is None:
            log(f'backfill {d}: no file')
            continue
        rows = list(day_rows(raw, d, symbols))
        with pg.conn() as c:
            c.execute('DELETE FROM wh_massive_options_eod WHERE day=%s AND underlying = ANY(%s)', (d, list(symbols)))
            with c.cursor() as cur:
                with cur.copy('COPY wh_massive_options_eod (underlying, expiry, side, strike, day, open, high, low, '
                              'close, volume, trades) FROM STDIN') as cp:
                    for r in rows:
                        cp.write_row(r)
        total += len(rows)
        if i % 25 == 0 or i == len(days) - 1:
            log(f'backfill {d} ({i + 1}/{len(days)}): {len(rows)} contracts, {total} so far')
    if creds.get('api_key'):
        stock_bars(creds['api_key'], symbols - set(INDEX_ROOTS), date.today(), log)
    return total


if __name__ == '__main__':          # python -m hub_services.source_manager.broker.massive_flatfiles backfill IBB [...]
    import sys
    from hub_services.common import pg, secrets
    if len(sys.argv) < 3 or sys.argv[1] != 'backfill':
        sys.exit('usage: massive_flatfiles backfill SYMBOL [SYMBOL ...]')
    with pg.conn() as c:
        ref = c.execute("SELECT credentials_ref FROM wh_connections WHERE connector_type = 'massive' "
                        "ORDER BY enabled DESC LIMIT 1").fetchone()
    if not ref:
        sys.exit('no massive connection')
    print('rows written:', backfill(secrets.credential(ref['credentials_ref'].split(':', 1)[1]), set(sys.argv[2:])))
