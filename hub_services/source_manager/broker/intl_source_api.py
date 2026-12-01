"""International macro statistics for the global crisis flags: BIS, OECD, Eurostat and STOXX. No keys.

credentials: none
keys:
  bis {flow, key}            -> DataFrame [value, period]   BIS SDMX, e.g. flow WS_LONG_CPI key M.DE.771 (CPI y/y %),
                                                            flow WS_CBPOL key M.CA (central bank policy rate %)
  oecd.rates {area, measure} -> DataFrame [value, period]   OECD Financial market data, monthly % p.a.:
                                                            measure IRLT (10-year government bond) or IR3TIB (3-month)
                                                            for an ISO3 area (CAN, DEU ...)
  oecd.gdp_outlook {area}    -> DataFrame [next_q, this_year, next_year, estimate]  OECD Economic Outlook real GDP growth
                                                            projections as published on the day of the fetch: the
                                                            first quarter after the latest (annualized q/q %) and the
                                                            two calendar years (% y/y), and estimate (next_q, else this_year); one row per fetch day
  eurostat.ppi {geo}         -> DataFrame [value, period]   Eurostat industrial producer prices, total industry, y/y %
  stoxx {index}              -> DataFrame [value, period]   STOXX daily index history, e.g. V2TX (VSTOXX)
  cbr.zcyc                   -> DataFrame [t0_25, t0_5, t0_75, t1, t2, t3, t5, t7, t10, t15, t20, t30, period]
                                                            Bank of Russia zero-coupon government (OFZ) yield curve,
                                                            daily, % by maturity in years; stamped 21:00 UTC of its day

Point-in-time: a monthly figure is stamped when it is normally public (the month's end plus LAG for that kind), or
the fetch time if that is earlier (it was public when read); a daily STOXX close at 18:00 UTC of its day.
"""
from __future__ import annotations

import io
import re
import shutil
import subprocess
import threading
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone

import pandas as pd

from hub_services.source_manager.broker.base import KeySpec, SourceConnector, point_in_time
from hub_services.source_manager.broker.http_util import Throttle

BIS_URL = 'https://stats.bis.org/api/v2/data/dataflow/BIS/{flow}/{version}/{key}?format=csv'
BIS_VERSION = {'WS_TC': '2.0'}           # each dataflow's structure version (default 1.0)
OECD_RATES = ('https://sdmx.oecd.org/public/rest/data/OECD.SDD.STES,DSD_STES@DF_FINMARK,4.0/'
              '{area}.M.{measure}......?startPeriod=1990-01&format=csv')
OECD_EO = ('https://sdmx.oecd.org/public/rest/data/OECD.ECO.MAD,DSD_EO@DF_EO,/'
           '.GDPV_ANNPCT.{freq}?startPeriod={start}&format=csv')       # every area in one download
EO_KEEP = 12 * 3600                    # the Economic Outlook downloads are shared by every area for this long
EUROSTAT = ('https://ec.europa.eu/eurostat/api/dissemination/statistics/1.0/data/sts_inpp_m'
            '?geo={geo}&nace_r2=B-E36&s_adj=NSA&unit=PCH_SM&indic_bt=PRC_PRR&format=JSON&lang=EN')
STOXX = 'https://www.stoxx.com/document/Indices/Current/HistoricalData/h_{index}.txt'
UA = {'User-Agent': 'Mozilla/5.0 (Arcium Data Hub)'}
# how long after a month ends its figure is normally public
# WS_TC (credit to the government, % of GDP, quarterly): out about 5.5 months after the quarter ends; stamps count
# from the end of the quarter's first month, so two more months
LAG = {'WS_LONG_CPI': pd.Timedelta(days=45), 'WS_CBPOL': pd.Timedelta(days=1), 'WS_TC': pd.Timedelta(days=61 + 168),
       'rates': pd.Timedelta(days=10), 'ppi': pd.Timedelta(days=35)}
STOXX_CLOSE = pd.Timedelta(hours=18)
_THROTTLE = {'bis': Throttle(1.0), 'oecd': Throttle(4.0), 'eurostat': Throttle(1.0), 'stoxx': Throttle(1.0),
             'cbr': Throttle(2.0)}
_EO: dict = {}                         # freq -> (monotonic time, {area: pd.Series})
_EO_LOCK = threading.Lock()


def _get(url: str, vendor: str, timeout: float = 120) -> str:
    _THROTTLE[vendor].wait()
    try:
        with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=timeout) as r:
            return r.read().decode('utf-8', 'replace')
    except urllib.error.HTTPError as exc:
        if exc.code == 404:
            return ''
        raise RuntimeError(f'HTTP {exc.code} from {url.split("?")[0]}') from None
    except urllib.error.URLError as exc:
        # stoxx.com leaves out its intermediate certificate and cbr.ru's chain is not in Python's store; curl
        # completes the chain from the system store
        if vendor in ('stoxx', 'cbr') and 'CERTIFICATE' in str(exc.reason).upper() and shutil.which('curl'):
            return subprocess.run(['curl', '-sfL', '-m', str(int(timeout)), '-A', UA['User-Agent'], url],
                                  capture_output=True, text=True, check=True).stdout
        raise RuntimeError(f'cannot reach {url.split("?")[0]}: {exc.reason}') from None


CBR_ZCYC = ('https://www.cbr.ru/eng/hd_base/zcyc_params/?UniDbQuery.Posted=True'
            '&UniDbQuery.From={start}&UniDbQuery.To={end}')
CBR_TENORS = ['t0_25', 't0_5', 't0_75', 't1', 't2', 't3', 't5', 't7', 't10', 't15', 't20', 't30']
CBR_STAMP = pd.Timedelta(hours=21)
FIRST_YEARS = 3                       # the first run reads this many years of the curve


def parse_cbr(html: str) -> pd.DataFrame:
    """The Bank of Russia zero-coupon yield curve page -> tenors by day (a row: the date, then 12 yields)."""
    rows = {}
    for tr in re.findall(r'<tr>(.*?)</tr>', html or '', re.S):
        cells = [re.sub(r'<[^>]+>', '', c).strip() for c in re.findall(r'<td[^>]*>(.*?)</td>', tr, re.S)]
        if len(cells) != 13 or not re.fullmatch(r'\d\d\.\d\d\.\d{4}', cells[0]):
            continue
        try:
            rows[pd.Timestamp(f'{cells[0][6:]}-{cells[0][3:5]}-{cells[0][:2]}')] = [float(c.replace(',', '.')) for c in cells[1:]]
        except ValueError:
            continue
    return pd.DataFrame.from_dict(rows, orient='index', columns=CBR_TENORS).sort_index()


def _empty() -> pd.DataFrame:
    return pd.DataFrame(columns=['value', 'period'], index=pd.DatetimeIndex([], tz='UTC', name='available'),
                        dtype='float64')


def month_stamped(s: pd.Series, lag: pd.Timedelta, now: pd.Timestamp) -> pd.DataFrame:
    """Monthly values (indexed by the month's first day) -> [value, period] stamped at month end + lag,
    or `now` when that is later than now (a figure read today was public today)."""
    s = pd.Series(s, dtype='float64').dropna().sort_index()
    s = s[~s.index.duplicated(keep='last')]
    if s.empty:
        return _empty()
    start = pd.DatetimeIndex(pd.to_datetime(s.index)).tz_localize(None).tz_localize('UTC')
    end = start + pd.offsets.MonthBegin(1)
    avail = pd.Series(end + lag).where(lambda a: a <= now, now)
    return point_in_time(avail.reset_index(drop=True), pd.Series(start), pd.DataFrame({'value': s.to_numpy()}))


def parse_sdmx_csv(text: str) -> pd.Series:
    """TIME_PERIOD / OBS_VALUE of an SDMX CSV, by period start."""
    if not text.strip():
        return pd.Series(dtype='float64')
    df = pd.read_csv(io.StringIO(text))
    if 'OBS_VALUE' not in df or 'TIME_PERIOD' not in df:
        return pd.Series(dtype='float64')
    periods = df['TIME_PERIOD'].astype(str).str.replace(           # 2026-Q3 -> 2026-07 (the quarter's first month)
        r'^(\d{4})-?Q(\d)$', lambda m: f'{m[1]}-{int(m[2]) * 3 - 2:02d}', regex=True)
    s = pd.Series(pd.to_numeric(df['OBS_VALUE'], errors='coerce').to_numpy(),
                  index=pd.to_datetime(periods, format='mixed', errors='coerce'))
    return s[s.index.notna()].dropna().sort_index()


def parse_eurostat(doc: dict) -> pd.Series:
    times = doc['dimension']['time']['category']['index']          # {period: position}
    pos = {v: k for k, v in times.items()}
    vals = {pos[int(i)]: v for i, v in (doc.get('value') or {}).items() if int(i) in pos}
    s = pd.Series(vals, dtype='float64')
    s.index = pd.to_datetime(s.index)
    return s.sort_index()


def parse_stoxx(text: str) -> pd.Series:
    df = pd.read_csv(io.StringIO(text), sep=';')
    s = pd.Series(pd.to_numeric(df['Indexvalue'], errors='coerce').to_numpy(),
                  index=pd.to_datetime(df['Date'], format='%d.%m.%Y', errors='coerce'))
    return s[s.index.notna()].dropna().sort_index()


def parse_eo(text: str) -> dict[str, pd.Series]:
    """An Economic Outlook CSV of every area -> {ISO3 area: series by period start}."""
    if not text.strip():
        return {}
    df = pd.read_csv(io.StringIO(text))
    if 'REF_AREA' not in df:
        return {}
    return {str(a): parse_sdmx_csv(g.to_csv(index=False)) for a, g in df.groupby('REF_AREA')}


def _eo(freq: str, start: str) -> dict[str, pd.Series]:
    with _EO_LOCK:
        hit = _EO.get(freq)
        if hit and time.monotonic() - hit[0] < EO_KEEP:
            return hit[1]
        got = parse_eo(_get(OECD_EO.format(freq=freq, start=start), 'oecd', 240))
        if not got:
            raise RuntimeError(f'the OECD Economic Outlook download ({freq}) was empty')
        _EO[freq] = (time.monotonic(), got)
        return got


def outlook_row(q: pd.Series, a: pd.Series, today: pd.Timestamp) -> dict:
    """The Economic Outlook's projections as of today: the first projected quarter that hasn't ended
    (q indexed by quarter start), and this and next calendar year."""
    qcur = pd.Timestamp(today.year, 3 * ((today.month - 1) // 3) + 1, 1)
    nq = q[q.index >= qcur] if len(q) else q
    by_year = {i.year: v for i, v in a.items()}
    row = {'next_q': float(nq.iloc[0]) if len(nq) else float('nan'),
           'this_year': float(by_year.get(today.year, float('nan'))),
           'next_year': float(by_year.get(today.year + 1, float('nan')))}
    # the estimate the flags compare with the latest actual: the next quarter, else this year (annual-only economies)
    row['estimate'] = row['next_q'] if row['next_q'] == row['next_q'] else row['this_year']
    return row


class IntlConnector(SourceConnector):
    connector_type = 'intl'

    def keys(self) -> dict[str, KeySpec]:
        day = 24 * 3600
        return {
            'bis': KeySpec('frame', {'flow': str, 'key': str}, incremental=False, default_interval=day, revisable=True,
                           description='BIS statistics (SDMX): consumer prices y/y (WS_LONG_CPI) and central bank '
                                       'policy rates (WS_CBPOL), monthly.', path='intl/bis/{flow}/{key}'),
            'oecd.rates': KeySpec('frame', {'area': str, 'measure': str}, incremental=False, default_interval=day,
                                  revisable=True,
                                  description='OECD monthly interest rates: 10-year government bond (IRLT) and '
                                              '3-month interbank or bill (IR3TIB), % p.a.',
                                  path='intl/oecd/rates/{area}/{measure}'),
            'oecd.gdp_outlook': KeySpec('frame', {'area': str}, incremental=True, default_interval=day,
                                        description='OECD Economic Outlook real GDP growth projections as published '
                                                    'each day: the next quarter (annualized q/q %) and this and next '
                                                    'year (% y/y).', path='intl/oecd/gdp_outlook/{area}'),
            'eurostat.ppi': KeySpec('frame', {'geo': str}, incremental=False, default_interval=day, revisable=True,
                                    description='Eurostat industrial producer prices, total industry, y/y %, monthly.',
                                    path='intl/eurostat/ppi/{geo}'),
            'stoxx': KeySpec('frame', {'index': str}, incremental=False, default_interval=6 * 3600,
                             description='STOXX daily index history (V2TX = VSTOXX, the EURO STOXX 50 volatility '
                                         'index).', path='intl/stoxx/{index}'),
            'cbr.zcyc': KeySpec('frame', {}, incremental=True, default_interval=6 * 3600,
                                description='Bank of Russia zero-coupon OFZ yield curve, daily, % at 3 months to 30 '
                                            'years (t0_25 ... t30).', path='intl/cbr/zcyc'),
        }

    @classmethod
    def growth_per_year(cls, key: str, params: dict) -> float | None:
        return {'stoxx': 252.0, 'oecd.gdp_outlook': 365.0, 'cbr.zcyc': 250.0}.get(key, 12.0)

    def fetch(self, key: str, params: dict, since: datetime | None):
        now = pd.Timestamp(datetime.now(timezone.utc))
        if key == 'bis':
            flow, k = str(params['flow']), str(params['key'])
            s = parse_sdmx_csv(_get(BIS_URL.format(flow=flow, version=BIS_VERSION.get(flow, '1.0'), key=k), 'bis'))
            if s.empty:
                raise RuntimeError(f'BIS has no observations for {flow}/{k}')
            return month_stamped(s, LAG.get(flow, pd.Timedelta(days=30)), now)
        if key == 'oecd.rates':
            area, measure = str(params['area']).upper(), str(params['measure']).upper()
            if measure not in ('IRLT', 'IR3TIB'):
                raise KeyError('measure must be IRLT or IR3TIB')
            s = parse_sdmx_csv(_get(OECD_RATES.format(area=area, measure=measure), 'oecd', 180))
            if s.empty:
                raise RuntimeError(f'the OECD has no {measure} for {area}')
            return month_stamped(s, LAG['rates'], now)
        if key == 'oecd.gdp_outlook':
            area = str(params['area']).upper()
            start = now.year - 1
            q = _eo('Q', f'{start}-Q1').get(area, pd.Series(dtype='float64'))
            a = _eo('A', str(start)).get(area, pd.Series(dtype='float64'))
            if q.empty and a.empty:
                raise RuntimeError(f'the OECD Economic Outlook has no GDP projection for {area}')
            day = now.normalize()
            if since is not None and pd.Timestamp(since).tz_convert('UTC').normalize() >= day:
                return pd.DataFrame(columns=['next_q', 'this_year', 'next_year', 'estimate'],
                                    index=pd.DatetimeIndex([], tz='UTC', name='available'), dtype='float64')
            row = outlook_row(q, a, now.tz_localize(None))
            return pd.DataFrame([row], index=pd.DatetimeIndex([now], name='available')).astype('float64')
        if key == 'eurostat.ppi':
            import json
            geo = str(params['geo']).upper()
            text = _get(EUROSTAT.format(geo=geo), 'eurostat')
            s = parse_eurostat(json.loads(text)) if text else pd.Series(dtype='float64')
            if s.empty:
                raise RuntimeError(f'Eurostat has no producer prices for {geo}')
            return month_stamped(s, LAG['ppi'], now)
        if key == 'stoxx':
            index = str(params['index']).lower()
            s = parse_stoxx(_get(STOXX.format(index=index), 'stoxx'))
            if s.empty:
                raise RuntimeError(f'STOXX has no history for {index.upper()}')
            days = pd.Series(pd.to_datetime(s.index).tz_localize('UTC'))
            return point_in_time(days + STOXX_CLOSE, days, pd.DataFrame({'value': s.to_numpy()}))
        if key == 'cbr.zcyc':
            start = (pd.Timestamp(since) - pd.Timedelta(days=10)) if since else now - pd.Timedelta(days=FIRST_YEARS * 365)
            df = parse_cbr(_get(CBR_ZCYC.format(start=start.strftime('%d.%m.%Y'), end=now.strftime('%d.%m.%Y')), 'cbr'))
            if df.empty:
                raise RuntimeError('the Bank of Russia yield curve page had no rows')
            days = pd.Series(pd.to_datetime(df.index).tz_localize('UTC'))
            out = point_in_time(days + CBR_STAMP, days, df.reset_index(drop=True))
            return out[out.index <= now]
        raise KeyError(f'intl has no key {key!r}')


def register(registry) -> None:
    registry.register('intl', IntlConnector)
