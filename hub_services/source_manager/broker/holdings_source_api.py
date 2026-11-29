"""ETF holdings from the fund issuers' public files — one source, four areas. No key.

keys (area.key), all {fund} -> frame of constituents, one row per holding:
  ssga.holdings      SPY, DIA, XLF, XLK, XLY, ... (State Street daily xlsx)
  nasdaq.holdings    QQQ (Nasdaq-100 list; QQQ holds exactly the index)
  vanguard.holdings  VUG, VTV, ... (Vanguard portfolio API, month end)
  sec.holdings       any fund filing N-PORT, e.g. IWO (iShares blocks scripted downloads):
                     quarter-end holdings, public ~60 days later; CUSIPs mapped to tickers
                     with OpenFIGI and cached in wh_cusip_tickers
columns: ticker (str), name (str), weight (fraction of the fund, 0..1), shares (float)
index: when the holdings are as of (+1µs per row so time stays unique); path holdings/<fund>

credentials: none, except sec.holdings uses hub.settings:edgar user_agent (the SEC needs a
contact in the User-Agent) — the connection's credentials ref is "hub.settings:edgar".
"""
from __future__ import annotations

import io
import json
import re
import threading
import time
import urllib.request
from datetime import datetime, timezone

import pandas as pd

from hub_services.source_manager.broker.base import CompositeConnector, KeySpec, SubApi

BROWSER_UA = 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/130.0 Safari/537.36'
_LOCK = threading.Lock()
STOCK_TICKER = r'[A-Z]{1,6}(\.[A-Z]{1,2})?'


def _get(url: str, headers: dict | None = None, timeout: int = 90) -> bytes:
    req = urllib.request.Request(url, headers={'User-Agent': BROWSER_UA, 'Accept': '*/*', **(headers or {})})
    with _LOCK:
        try:
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return r.read()
        finally:
            time.sleep(0.3)


def _ticker(t) -> str:
    """Issuer ticker -> one form for every source: upper case, class shares with a dot (BRK.B)."""
    t = str(t or '').strip().upper()
    return t.replace('/', '.').replace(' ', '.')


def _frame(rows: list[dict], as_of: pd.Timestamp) -> pd.DataFrame:
    df = pd.DataFrame(rows, columns=['ticker', 'name', 'weight', 'shares'])
    df = df[df['ticker'].astype(bool)].copy()
    df['ticker'] = df['ticker'].map(_ticker)
    # Stocks only: futures the funds hold (IXRZ6, ...) and odd ids (2602335D) are not tickers.
    df = df[df['ticker'].str.fullmatch(STOCK_TICKER)]
    df['weight'] = pd.to_numeric(df['weight'], errors='coerce').astype('float64')
    df['shares'] = pd.to_numeric(df['shares'], errors='coerce').astype('float64')
    df = df.groupby('ticker', as_index=False).agg({'name': 'first', 'weight': 'sum', 'shares': 'sum'})
    df = df.sort_values('weight', ascending=False, kind='stable').reset_index(drop=True)
    if df.empty:
        raise RuntimeError('holdings file had no stock rows')
    as_of = as_of.tz_localize('UTC') if as_of.tzinfo is None else as_of.tz_convert('UTC')
    df.index = pd.DatetimeIndex(as_of + pd.to_timedelta(range(len(df)), unit='us'), name='as_of')
    return df


class _HoldingsApi(SubApi):
    description = ''

    def keys(self) -> dict[str, KeySpec]:
        return {'holdings': KeySpec('frame', {'fund': str}, incremental=False, default_interval=24 * 3600,
                                    description=self.description, path='holdings/{fund}')}

    @classmethod
    def growth_per_year(cls, key: str, params: dict) -> float | None:
        return None

    def fetch(self, key: str, params: dict, since: datetime | None):
        if key != 'holdings':
            raise KeyError(f'holdings {self.name} has no key {key!r}')
        return self.holdings(params['fund'].upper())


class SsgaApi(_HoldingsApi):
    name = 'ssga'
    description = 'State Street SPDR holdings (daily xlsx): SPY, DIA and the Select Sector SPDRs.'

    def holdings(self, fund: str) -> pd.DataFrame:
        raw = _get(f'https://www.ssga.com/us/en/intermediary/library-content/products/fund-data/etfs/us/'
                   f'holdings-daily-us-en-{fund.lower()}.xlsx')
        sheet = pd.read_excel(io.BytesIO(raw), header=None)
        as_of = next((m.group(1) for v in sheet.iloc[:6, 1].astype(str) if (m := re.search(r'As of (.+)', v))), None)
        head = next(i for i in range(min(15, len(sheet))) if str(sheet.iloc[i, 0]).strip() == 'Name')
        df = sheet.iloc[head + 1:].copy()
        df.columns = [str(c).strip() for c in sheet.iloc[head]]
        df = df[df['Ticker'].notna() & df['Weight'].notna()]
        df = df[~df['Ticker'].astype(str).str.strip().isin(['-', 'CASH_USD', ''])]
        rows = [{'ticker': r['Ticker'], 'name': r['Name'], 'weight': float(r['Weight']) / 100.0,
                 'shares': r.get('Shares Held')} for _, r in df.iterrows()]
        return _frame(rows, pd.Timestamp(as_of) if as_of else pd.Timestamp.now(tz='UTC').normalize())


class NasdaqApi(_HoldingsApi):
    name = 'nasdaq'
    description = 'Nasdaq-100 members for QQQ (the fund holds the index); equal weights are not given.'

    def holdings(self, fund: str) -> pd.DataFrame:
        if fund != 'QQQ':
            raise ValueError('nasdaq.holdings covers QQQ (the Nasdaq-100) only')
        body = json.loads(_get('https://api.nasdaq.com/api/quote/list-type/nasdaq100',
                               {'Accept': 'application/json, text/plain, */*'}))
        data = body['data']
        rows = data['data']['rows']
        caps = {r['symbol']: float(str(r.get('marketCap') or '0').replace(',', '') or 0) for r in rows}
        total = sum(caps.values()) or 1.0
        out = [{'ticker': r['symbol'], 'name': r.get('companyName'), 'weight': caps[r['symbol']] / total, 'shares': None}
               for r in rows]
        as_of = pd.Timestamp(data.get('date')) if data.get('date') else pd.Timestamp.now(tz='UTC').normalize()
        return _frame(out, as_of)


class VanguardApi(_HoldingsApi):
    name = 'vanguard'
    description = 'Vanguard ETF stock holdings (month end): VUG, VTV, VOO, ...'

    def holdings(self, fund: str) -> pd.DataFrame:
        rows, start, as_of = [], 1, None
        while True:
            body = json.loads(_get(f'https://investor.vanguard.com/vmf/api/{fund}/portfolio-holding/stock'
                                   f'?start={start}&count=500', {'Accept': 'application/json'}))
            ents = (body.get('fund') or {}).get('entity') or []
            for e in ents:
                as_of = as_of or e.get('asOfDate')
                rows.append({'ticker': e.get('ticker'), 'name': e.get('longName') or e.get('shortName'),
                             'weight': float(e.get('percentWeight') or 0) / 100.0, 'shares': e.get('sharesHeld')})
            total = int(body.get('size') or len(rows))
            if not ents or len(rows) >= total:
                break
            start += len(ents)
        if not rows:
            raise RuntimeError(f'Vanguard returned no holdings for {fund}')
        return _frame(rows, pd.Timestamp(as_of) if as_of else pd.Timestamp.now(tz='UTC').normalize())


class SecApi(_HoldingsApi):
    """Holdings from the fund's latest N-PORT filing at the SEC."""
    name = 'sec'
    description = 'Quarter-end holdings from SEC N-PORT filings (any registered fund, e.g. IWO); ~60 days late.'

    def _sec(self, url: str) -> bytes:
        ua = (self.parent.credentials or {}).get('user_agent')
        if not ua:
            raise ValueError('sec.holdings needs hub.settings:edgar user_agent (the SEC wants a contact address)')
        return _get(url, {'User-Agent': ua})

    def holdings(self, fund: str) -> pd.DataFrame:
        series = self._series_id(fund)
        atom = self._sec(f'https://www.sec.gov/cgi-bin/browse-edgar?action=getcompany&CIK={series}&type=NPORT-P'
                         f'&dateb=&owner=include&count=10&output=atom').decode('utf-8', 'replace')
        hrefs = re.findall(r'<filing-href>([^<]+)', atom)
        if not hrefs:
            raise RuntimeError(f'no N-PORT filings for {fund} ({series})')
        index = self._sec(hrefs[0]).decode('utf-8', 'replace')
        docs = [h for h in re.findall(r'href="(/Archives/[^"]+primary_doc\.xml)"', index) if '/xsl' not in h]
        doc = self._sec('https://www.sec.gov' + docs[0]).decode('utf-8', 'replace')
        period = re.search(r'<repPdDate>([^<]+)', doc).group(1)
        items = []
        for h in re.findall(r'<invstOrSec>(.*?)</invstOrSec>', doc, re.S):
            if '<assetCat>EC</assetCat>' not in h or '<payoffProfile>Long' not in h:
                continue
            cusip = (re.search(r'<cusip>([^<]+)', h) or [None, None])[1]
            items.append({'cusip': cusip, 'name': re.search(r'<name>([^<]+)', h).group(1),
                          'weight': float((re.search(r'<pctVal>([^<]+)', h) or [0, 0])[1]) / 100.0,
                          'shares': float((re.search(r'<balance>([^<]+)', h) or [0, 0])[1])})
        tickers = cusip_tickers([i['cusip'] for i in items if i['cusip']])
        rows = [{'ticker': tickers.get(i['cusip']), 'name': i['name'], 'weight': i['weight'], 'shares': i['shares']}
                for i in items if tickers.get(i['cusip'])]
        return _frame(rows, pd.Timestamp(period))

    def _series_id(self, fund: str) -> str:
        cache = self.__dict__.setdefault('_series', {})
        if fund not in cache:
            mf = json.loads(self._sec('https://www.sec.gov/files/company_tickers_mf.json'))
            f = mf['fields']
            cache.update({r[f.index('symbol')]: r[f.index('seriesId')] for r in mf['data']})
        if fund not in cache:
            raise ValueError(f'{fund} is not a registered fund at the SEC')
        return cache[fund]


def cusip_tickers(cusips: list[str]) -> dict[str, str]:
    """CUSIP -> US ticker, from the wh_cusip_tickers cache, asking OpenFIGI (free, no key:
    10 ids per request, 25 requests a minute) for the ones not seen before."""
    from hub_services.common import pg
    cusips = sorted({c for c in cusips if c})
    with pg.conn() as c:
        known = {r['cusip']: r['ticker'] for r in c.execute(
            'SELECT cusip, ticker FROM wh_cusip_tickers WHERE cusip = ANY(%s)', (cusips,)).fetchall()}
    todo = [x for x in cusips if x not in known]
    for i in range(0, len(todo), 10):
        batch = todo[i:i + 10]
        body = json.dumps([{'idType': 'ID_CUSIP', 'idValue': x, 'exchCode': 'US'} for x in batch]).encode()
        req = urllib.request.Request('https://api.openfigi.com/v3/mapping', data=body,
                                     headers={'Content-Type': 'application/json'})
        for attempt in range(4):
            try:
                with urllib.request.urlopen(req, timeout=60) as r:
                    answers = json.load(r)
                break
            except urllib.error.HTTPError as exc:
                if exc.code != 429 or attempt == 3:
                    raise
                time.sleep(15)
        found = {}
        for x, a in zip(batch, answers):
            hits = [d for d in a.get('data') or [] if d.get('ticker') and d.get('marketSector') == 'Equity']
            found[x] = hits[0]['ticker'].replace('/', '.') if hits else ''
        with pg.conn() as c:
            for x, t in found.items():
                c.execute('INSERT INTO wh_cusip_tickers (cusip, ticker) VALUES (%s, %s) '
                          'ON CONFLICT (cusip) DO UPDATE SET ticker = EXCLUDED.ticker, mapped_at = now()', (x, t))
        known.update(found)
        time.sleep(2.5)                                    # stay under 25 requests a minute
    return {k: v for k, v in known.items() if v}


class HoldingsConnector(CompositeConnector):
    connector_type = 'holdings'
    sub_apis = (SsgaApi, NasdaqApi, VanguardApi, SecApi)


def register(registry) -> None:
    registry.register('holdings', HoldingsConnector)
