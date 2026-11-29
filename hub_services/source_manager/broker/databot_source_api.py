"""The Data Hub bot: statistics calculated from what the warehouse already records. It never reaches outside.

credentials: none
connection: datahub (the Data Hub's own processing)
  key: stats {ticker}   -> frames  stats/<ticker>/quarterly and /daily
  key: filings {ticker} -> frames  filing_ticks/<ticker>/8-K, /4 and /13D: one row per filing at acceptance (tick)
  key: estimates {ticker} -> frame estimates/<ticker>: per announcement, the EPS estimate then and a month before,
                         the actual, and the next quarter's estimate as of the announcement (databot/estimates.py)

Reads, for one stock: its EDGAR financials (sec_edgar facts), its daily closes (Webull, else Yahoo), the market's
daily closes (SPY) and the 10-year Treasury yield (FRED DGS10). Writes the reference series hub_services/
source_manager/databot/stats.py describes: stub (LTM) financials and balance-sheet ratios per filing, and daily
E/P, P/B, EV, beta, CAPM, WACC and the DCF value with its range. Each row is stamped when all its inputs were public.
"""
from __future__ import annotations

from datetime import datetime

import pandas as pd

from hub_services.source_manager.broker.base import KeySpec, SourceConnector
from hub_services.source_manager.databot import estimates, filing_ticks, stats

CLOSE_UTC = pd.Timedelta(hours=21)        # a daily bar's close is known after 4 pm New York
PRICE_HOOKS = ('webull_stocks.stocks.candles.D.{t}', 'webull_stocks.etfs.candles.D.{t}',
               'yahoo.stocks.candles.D.{t}', 'yahoo.etfs.candles.D.{t}')
FACTS_HOOK = 'sec_edgar.facts._statements.{t}'
RF_HOOK = 'fred.series.DGS10'
FILINGS_HOOK = 'sec_edgar.filings.{t}'
EARNINGS_HOOK = 'yahoo.stocks.earnings.{t}'
MARKET = 'SPY'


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
            path='estimates/{ticker}')}

    @classmethod
    def growth_per_year(cls, key: str, params: dict) -> float | None:
        # rows a year for ONE stream (the storage planner applies this to each field of the hook)
        if key == 'filings':
            return 60.0
        if key == 'estimates':
            return 4.0      # one row per quarterly announcement     # a Form 4 field: about 60 insider filings a year (8-K fields fewer)
        return 252.0        # a daily stats field (the quarterly fields add 4)

    def fetch(self, key: str, params: dict, since: datetime | None):
        ticker = str(params['ticker']).upper()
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
