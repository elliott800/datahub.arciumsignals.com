"""The Data Hub bot: statistics calculated from what the warehouse already records. It never reaches outside.

credentials: none
connection: datahub (the Data Hub's own processing)
  key: stats {ticker}   -> frames  stats/<ticker>/quarterly and /daily
  key: filings {ticker} -> frames  filing_ticks/<ticker>/8-K, /4 and /13D: one row per filing at acceptance (tick)
  key: estimates {ticker} -> frame estimates/<ticker>: per announcement, the EPS estimate then and a month before,
                         the actual, and the next quarter's estimate as of the announcement (databot/estimates.py)
  key: crisisflags {economy} -> frames crisis_flags/<economy>/flags and /notes: the global crisis flags (the
                         Macro_Workbook Flags sheet) for one economy, one row per weekday over the last two years,
                         each from what was public that day (databot/crisis_flags.py, economies in economies.json)
  key: seasonaltable {ticker} -> frame seasonal_table/<ticker>: the Macro Cycle tab's seasonal table for one
                         instrument, one row a day stamped at 00:00 Rome (session rome_midnight): month stats over the
                         completed years, this year's months so far, year to date (databot/seasonal_table.py)

Reads, for one stock: its EDGAR financials (sec_edgar facts), its daily closes (Webull, else Yahoo), the market's
daily closes (SPY) and the 10-year Treasury yield (FRED DGS10). Writes the reference series hub_services/
source_manager/databot/stats.py describes: stub (LTM) financials and balance-sheet ratios per filing, and daily
E/P, P/B, EV, beta, CAPM, WACC and the DCF value with its range. Each row is stamped when all its inputs were public.
"""
from __future__ import annotations

import json
import os
import re
from datetime import datetime, timezone

import pandas as pd

from hub_services.source_manager.broker.base import KeySpec, SourceConnector
from hub_services.source_manager import market_hours
from hub_services.source_manager.databot import crisis_flags, estimates, filing_ticks, seasonal_table, seasonals, stats

CLOSE_UTC = pd.Timedelta(hours=21)        # a daily bar's close is known after 4 pm New York
PRICE_HOOKS = ('webull_stocks.stocks.candles.D.{t}', 'webull_stocks.etfs.candles.D.{t}',
               'yahoo.stocks.candles.D.{t}', 'yahoo.etfs.candles.D.{t}')
FACTS_HOOK = 'sec_edgar.facts._statements.{t}'
RF_HOOK = 'fred.series.DGS10'
FILINGS_HOOK = 'sec_edgar.filings.{t}'
EARNINGS_HOOK = 'yahoo.stocks.earnings.{t}'
MARKET = 'SPY'
ECONOMIES_FILE = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), 'databot', 'economies.json')
FLAG_DAYS = 2 * 365                       # the flags are kept (and recomputed each run) for this many days
FLAG_STAMP = pd.Timedelta(hours=22)       # each day's flags are taken at 22:00 UTC, after the US close
RATING_AGENCIES = ('sp', 'moodys', 'fitch')
PART_HOOKS = {'fred': ['fred.series.{i}'], 'putcall': ['cboe.putcall.{i}'], 'eurostat': ['intl.eurostat.ppi.{i}'],
              'stoxx': ['intl.stoxx.{i}'], 'bis': ['intl.bis.{i}'], 'oecd': ['intl.oecd.rates.{i}'],
              'outlook': ['intl.oecd.gdp_outlook.{i}'], 'conflict': ['alerts.conflict.{i}'],
              'cbr': ['intl.cbr.zcyc']}


def _pg():
    from hub_services.common import pg
    return pg


def _closes(ticker: str) -> pd.Series:
    """Daily closes of the source with the most bars, stamped after the close."""
    pg = _pg()
    with pg.conn() as c:
        best = c.execute("""
            SELECT s.series_id FROM wh_series s WHERE s.store = 'ohlcv' AND s.hook_id = ANY(%s)
            ORDER BY s.n_rows DESC LIMIT 1""", ([h.format(t=ticker) for h in PRICE_HOOKS],)).fetchone()
        if not best:
            return pd.Series(dtype='float64')
        rows = c.execute('SELECT ts, close FROM wh_ohlcv WHERE series_id = %s ORDER BY ts', (best['series_id'],)).fetchall()
    if not rows:
        return pd.Series(dtype='float64')
    idx = pd.DatetimeIndex([pd.Timestamp(r['ts']).tz_convert('UTC').normalize() + CLOSE_UTC for r in rows])
    s = pd.Series([float(r['close']) for r in rows], index=idx, dtype='float64')
    return s[~s.index.duplicated(keep='last')]


def _closes_spliced(symbol: str) -> list[list]:
    """[[ms, close], ...] of the freshest enabled daily source, with earlier years another source stored (Yahoo's full
    history, kept after Webull took over) spliced in front: the closes the midend serves the site's charts."""
    pg = _pg()
    with pg.conn() as c:
        found = c.execute("""
            SELECT s.series_id, s.first_ts FROM wh_series s JOIN wh_hooks h ON h.hook_id = s.hook_id
            WHERE s.store = 'ohlcv' AND h.key LIKE '%%candles' AND h.params->>'data_rate' = 'D'
              AND (upper(h.params->>'instrument') = %s OR upper(h.params->>'ticker') = %s)
            ORDER BY h.enabled DESC, date_trunc('day', s.last_ts) DESC NULLS LAST, s.n_rows DESC NULLS LAST""",
            (symbol, symbol)).fetchall()
        if not found:
            return []

        def bars(sid):
            rows = c.execute('SELECT ts, close FROM wh_ohlcv WHERE series_id = %s ORDER BY ts', (sid,)).fetchall()
            return [[int(pd.Timestamp(r['ts']).timestamp() * 1000), float(r['close'])]
                    for r in rows if r['close'] is not None]

        s = found[0]
        pts = bars(s['series_id'])
        early = [o for o in found[1:] if o['first_ts'] and s['first_ts'] and o['first_ts'] < s['first_ts']]
        if pts and early:
            pts = seasonal_table.splice_history(pts, bars(min(early, key=lambda o: o['first_ts'])['series_id']))
    return pts


def _facts(ticker: str) -> dict:
    """{concept: {'q': frame, 'a': frame}} of [avail, end, value] from the stored EDGAR financials."""
    pg = _pg()
    with pg.conn() as c:
        rows = c.execute("""
            SELECT s.part, s.field, v.ts, v.value FROM wh_series s JOIN wh_values v USING (series_id)
            WHERE s.hook_id = %s AND s.field IN ('value', 'period')""", (FACTS_HOOK.format(t=ticker),)).fetchall()
    if not rows:
        return {}
    df = pd.DataFrame(rows).pivot_table(index=['part', 'ts'], columns='field', values='value', aggfunc='last').reset_index()
    out: dict[str, dict[str, pd.DataFrame]] = {}
    for part, g in df.groupby('part'):
        concept, kind = (part[:-7], 'a') if part.endswith('.annual') else (part, 'q')
        f = pd.DataFrame({'avail': pd.to_datetime(g['ts'], utc=True),
                          'end': pd.to_datetime(g['period'], unit='s', utc=True), 'value': g['value'].astype('float64')})
        out.setdefault(concept, {})[kind] = f.dropna().reset_index(drop=True)
    return out


def _rf() -> pd.Series:
    pg = _pg()
    with pg.conn() as c:
        rows = c.execute("""
            SELECT v.ts, v.value FROM wh_series s JOIN wh_values v USING (series_id)
            WHERE s.hook_id = %s AND s.field = 'value' ORDER BY v.ts""", (RF_HOOK,)).fetchall()
    return pd.Series([float(r['value']) for r in rows], index=pd.DatetimeIndex([r['ts'] for r in rows]), dtype='float64') \
        if rows else pd.Series(dtype='float64')


def _slug(s: str) -> str:
    return re.sub(r'[^A-Za-z0-9_.+-]', '_', s)


def economies() -> list[dict]:
    with open(ECONOMIES_FILE, encoding='utf-8') as f:
        return json.load(f)['economies']


def _values(hook_id: str, field: str = 'value') -> pd.Series:
    """A recorded numeric field by when each value became public."""
    pg = _pg()
    with pg.conn() as c:
        rows = c.execute("""
            SELECT v.ts, v.value FROM wh_series s JOIN wh_values v USING (series_id)
            WHERE s.hook_id = %s AND s.field = %s AND v.value IS NOT NULL ORDER BY v.ts""", (hook_id, field)).fetchall()
    if not rows:
        return pd.Series(dtype='float64')
    s = pd.Series([float(r['value']) for r in rows],
                  index=pd.DatetimeIndex([pd.Timestamp(r['ts']).tz_convert('UTC') for r in rows]), dtype='float64')
    return s[~s.index.duplicated(keep='last')]


def _part(part: str) -> pd.Series:
    """One recorded part as the economies table names it (fred:ID, price:SYMBOL, bis:FLOW.KEY, oecd:ISO3.MEASURE,
    eurostat:GEO, stoxx:INDEX, outlook:ISO3, putcall:RATIO, conflict:COUNTRY)."""
    kind, _, ident = part.partition(':')
    if kind == 'price':
        return _closes(_slug(ident))
    field = 'estimate' if kind == 'outlook' else ident if kind == 'cbr' else 'value'    # cbr:t10 = the 10-year
    for h in PART_HOOKS.get(kind, []):
        s = _values(_slug(h.format(i=ident)), field)
        if len(s):
            return s
    return pd.Series(dtype='float64')


def _records(hook_id: str) -> pd.DataFrame:
    """A recorded frame that holds text (stored as JSON rows), indexed by time."""
    pg = _pg()
    with pg.conn() as c:
        rows = c.execute("""SELECT idx_time, data FROM wh_records WHERE hook_id = %s AND run_key = ''
                            AND idx_time IS NOT NULL ORDER BY idx_time""", (hook_id,)).fetchall()
    if not rows:
        return pd.DataFrame()
    return pd.DataFrame([r['data'] for r in rows],
                        index=pd.DatetimeIndex([pd.Timestamp(r['idx_time']).tz_convert('UTC') for r in rows]))


def _rating(country: str) -> dict:
    out = {}
    for a in RATING_AGENCIES:
        f = next(iter(_frames(f'sovereign.rating.{a}.{country}').values()), None)
        if f is not None and 'value' in f:
            out[a] = f
    return out


def crisis_data(econ: dict) -> dict:
    raw = {p: _part(p) for p in crisis_flags.parts_of(econ)}
    return {'series': crisis_flags.prepare(econ, raw), 'ratings': _rating(econ['rating']) if econ.get('rating') else {},
            'disasters': _records('alerts.disasters'), 'outbreaks': _records('alerts.outbreaks'),
            'conflict': _part(f"conflict:{econ['rating']}") if econ.get('iso3') and econ.get('rating') else None,
            'news': _records(f"alerts.news.{_slug(econ['rating'])}") if econ.get('iso3') and econ.get('rating') else None}


def flag_days(now: datetime) -> pd.DatetimeIndex:
    """Weekdays of the last FLAG_DAYS whose 22:00 UTC has passed."""
    end = pd.Timestamp(now).tz_convert('UTC')
    days = pd.bdate_range(end.normalize() - pd.Timedelta(days=FLAG_DAYS), end.normalize(), tz='UTC') + FLAG_STAMP
    return days[days <= end]


def _filings(ticker: str, since: datetime | None) -> list[dict]:
    """The stock's stored 8-K, Form 4 and 13D filings (accepted after `since`)."""
    forms = [f for fs in filing_ticks.FORMS.values() for f in fs]
    pg = _pg()
    with pg.conn() as c:
        rows = c.execute("""
            SELECT idx_time, data FROM wh_records WHERE hook_id = %s AND run_key = '' AND idx_time IS NOT NULL
              AND data->>'form' = ANY(%s) AND (%s::timestamptz IS NULL OR idx_time > %s::timestamptz)
            ORDER BY idx_time""", (FILINGS_HOOK.format(t=ticker), forms, since, since)).fetchall()
    return [{'time': r['idx_time'], 'data': r['data']} for r in rows]


def _frames(hook_id: str) -> dict[str, pd.DataFrame]:
    """A recorded frames hook's numeric frames, {part: frame indexed by time}."""
    pg = _pg()
    with pg.conn() as c:
        rows = c.execute("""
            SELECT s.part, s.field, v.ts, v.value FROM wh_series s JOIN wh_values v USING (series_id)
            WHERE s.hook_id = %s""", (hook_id,)).fetchall()
    if not rows:
        return {}
    df = pd.DataFrame(rows)
    out = {}
    for part, g in df.groupby('part'):
        f = g.pivot_table(index='ts', columns='field', values='value', aggfunc='last')
        f.index = pd.DatetimeIndex(pd.to_datetime(f.index, utc=True))
        out[part] = f.astype('float64').sort_index()
    return out


class DataBotConnector(SourceConnector):
    connector_type = 'databot'

    def keys(self) -> dict[str, KeySpec]:
        return {'stats': KeySpec(
            output_kind='frames', params={'ticker': str}, incremental=False, default_interval=6 * 3600,
            description='Calculated stock statistics from the warehouse: stub (LTM) financials and balance-sheet '
                        'ratios per filing; daily E/P, P/B, EV, beta, CAPM, WACC and DCF value.',
            path='stats/{ticker}'),
            'filings': KeySpec(
            output_kind='frames', params={'ticker': str}, incremental=True, default_interval=3600,
            description="Tick series of the stock's filings from the warehouse's EDGAR filings: 8-K items and events, "
                        'Form 4 insider trades (shares, value, role) and 13D large-holder filings, at acceptance time.',
            path='filing_ticks/{ticker}'),
            'estimates': KeySpec(
            output_kind='frame', params={'ticker': str}, incremental=False, default_interval=6 * 3600,
            description='Per earnings announcement: the EPS estimate at the announcement and a month before, the '
                        "reported EPS, the next quarter's estimate as of the announcement, the surprise and the "
                        'revision over the month, from the recorded Yahoo earnings.',
            path='estimates/{ticker}'),
            'crisisflags': KeySpec(
            output_kind='frames', params={'economy': str}, incremental=False, default_interval=6 * 3600,
            revisable=True,
            description='Global crisis flags for one economy (the Macro_Workbook Flags sheet): yield curve, capacity, '
                        'index drop and rise, Sahm rule, put/call, GDP and its estimate, transport, unemployment, '
                        'volatility, main export price, CPI and PPI, each with its bearish / bullish signal, the '
                        'weighted counts and status; and the crisis notes (sovereign rating, earthquakes, outbreaks, '
                        'war coverage). One row per weekday over two years, each from what was public that day.',
            path='crisis_flags/{economy}'),
            'seasonals': KeySpec(
            output_kind='frames', params={'ticker': str}, incremental=False, default_interval=24 * 3600,
            description="Seasonals bot: the instrument's seasonal statistics, recomputed at each month end from the "
                        'closes public then: monthly / quarterly / weekday return stats (n, share up, mean, median, std, '
                        'min, max), the month, quarter and year-to-date returns, and a summary (skew, kurtosis, best and '
                        'worst month, share of up years, 12-month fractal efficiency). One row a month.',
            path='seasonals/{ticker}'),
            'seasonaltable': KeySpec(
            output_kind='frame', params={'ticker': str}, optional={'session': str}, incremental=False,
            default_interval=24 * 3600,
            description="The Macro Cycle tab's seasonal table for one instrument, one row a day stamped at 00:00 Rome "
                        '(run it with session rome_midnight): for each calendar month over the completed years the '
                        "share of up years, mean, std, min, max and years; this year's monthly returns so far, the "
                        'month still running, year to date and the average year to date.',
            path='seasonal_table/{ticker}')}

    @classmethod
    def growth_per_year(cls, key: str, params: dict) -> float | None:
        # rows a year for ONE stream (the storage planner applies this to each field of the hook)
        if key == 'filings':
            return 60.0
        if key == 'crisisflags':
            return 261.0    # one row a weekday
        if key == 'estimates':
            return 4.0      # one row per quarterly announcement
        if key == 'seasonaltable':
            return 365.0    # one row a day
        if key == 'seasonals':
            return 12.0     # one row a month     # a Form 4 field: about 60 insider filings a year (8-K fields fewer)
        return 252.0        # a daily stats field (the quarterly fields add 4)

    def fetch(self, key: str, params: dict, since: datetime | None):
        ticker = str(params.get('ticker', '')).upper()      # crisisflags takes an economy, not a ticker
        if key == 'filings':
            return filing_ticks.ticks(_filings(ticker, since))
        if key == 'estimates':
            fr = _frames(EARNINGS_HOOK.format(t=ticker))
            if 'announcements' not in fr:
                raise RuntimeError(f'no Yahoo earnings recorded for {ticker} yet')
            out = estimates.build(fr['announcements'], fr.get('trend'))
            if out.empty:
                raise RuntimeError(f'no announcements with an estimate or actual for {ticker}')
            return out
        if key == 'seasonals':
            closes = _closes(_slug(ticker))                       # ^GSPC is recorded as _GSPC
            if closes.empty:
                raise RuntimeError(f'no recorded closes for {ticker} yet')
            out = seasonals.compute(closes)
            if not out:
                raise RuntimeError(f'{ticker}: under two years of monthly closes recorded')
            return out
        if key == 'seasonaltable':
            stamp = market_hours.last_rome_midnight()           # the day's row, whenever in the day it runs
            out = seasonal_table.row(_closes_spliced(ticker), stamp.date())
            if out is None:
                raise RuntimeError(f'{ticker}: under two completed years of daily closes recorded')
            return pd.DataFrame([out], index=pd.DatetimeIndex([stamp.astimezone(timezone.utc)], name='available'))
        if key == 'crisisflags':
            code = str(params['economy']).upper()
            econ = next((e for e in economies() if e['code'] == code), None)
            if econ is None:
                raise KeyError(f'no economy {code!r} in economies.json')
            data = crisis_data(econ)
            if not any(len(s) for s in data['series'].values()) and not data['ratings']:
                raise RuntimeError(f'nothing recorded yet for {code}')
            return crisis_flags.history(econ, data, flag_days(datetime.now(timezone.utc)))
        if key != 'stats':
            raise KeyError(f'databot has no key {key!r}')
        facts = _facts(ticker)
        if not facts:
            raise RuntimeError(f'no EDGAR financials recorded for {ticker} yet')
        prices = _closes(ticker)
        if prices.empty:
            raise RuntimeError(f'no daily closes recorded for {ticker} yet')
        out = stats.compute(facts, prices, _closes(MARKET), _rf())
        for k, f in out.items():
            out[k] = f.astype('float64')
        return out


def register(registry) -> None:
    registry.register('databot', DataBotConnector)
