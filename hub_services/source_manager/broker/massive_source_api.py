"""Massive (formerly Polygon.io): daily bars for US stocks and option contracts. Free key: massive.com
(Dashboard -> API Keys). The free Basic plans allow 5 requests a minute and 2 years of history, end of day.

credentials: {"api_key": "..."}
keys:
  stocks.daily   {ticker}                         -> DataFrame [open, high, low, close, volume, vwap, trades]
  options.daily  {contract}  e.g. O:NVDA270122C00140000 (O:<underlying><yymmdd><C|P><strike x 1000, 8 digits>)
                                                  -> DataFrame [open, high, low, close, volume, vwap, trades]

Point-in-time: a day's bar is final after the 4 pm ET close, so each row is indexed at 16:00 New York time of its
trading day; `period` is the trading day.
"""
from __future__ import annotations

from datetime import date, datetime, timedelta

import pandas as pd

from hub_services.source_manager.broker.base import KeySpec, SourceConnector

BASE = 'https://api.massive.com'
AGGS = BASE + '/v2/aggs/ticker/{ticker}/range/1/day/{start}/{end}'
HISTORY_DAYS = 730                       # the free plans' 2 years
EOD_CALLS_PER_RUN = 24                # 24 calls = about 5 minutes of the shared 5-a-minute budget
COLS = {'o': 'open', 'h': 'high', 'l': 'low', 'c': 'close', 'v': 'volume', 'vw': 'vwap', 'n': 'trades'}


def bars_frame(results: list[dict]) -> pd.DataFrame:
    """Massive day aggregates -> a frame indexed at each day's 16:00 New York close (pure, tested)."""
    if not results:
        return pd.DataFrame(columns=list(COLS.values()),
                            index=pd.DatetimeIndex([], tz='UTC', name='available'))
    df = pd.DataFrame(results)
    day = pd.to_datetime(df['t'], unit='ms', utc=True).dt.tz_convert('America/New_York').dt.normalize()
    out = pd.DataFrame({name: pd.to_numeric(df[k], errors='coerce') if k in df else float('nan')
                        for k, name in COLS.items()})
    out['period'] = (day.dt.tz_convert('UTC') - pd.Timestamp(0, tz='UTC')).dt.total_seconds()
    out.index = pd.DatetimeIndex((day + pd.Timedelta(hours=16)).dt.tz_convert('UTC'), name='available')
    return out[~out.index.duplicated(keep='last')].sort_index()


class MassiveConnector(SourceConnector):
    connector_type = 'massive'

    def __init__(self, credentials: dict) -> None:
        super().__init__(credentials)
        if not self.credentials.get('api_key'):
            raise ValueError('massive credentials need api_key (free at massive.com: Dashboard -> API Keys)')

    def keys(self) -> dict[str, KeySpec]:
        bar = dict(output_kind='frame', incremental=True, default_interval=24 * 3600)
        return {
            'stocks.daily': KeySpec(params={'ticker': str}, path='stocks/massive/{ticker}/D',
                                    description='Daily bars for one US stock (up to 2 years on the free plan).', **bar),
            'options.daily': KeySpec(params={'contract': str}, path='options/massive/{contract}/D',
                                     description='Daily bars for one option contract, e.g. O:NVDA270122C00140000.',
                                     **bar),
            'options.flatfiles': KeySpec(output_kind='frames', params={}, incremental=True, default_interval=3 * 3600,
                                         path='options/massive_flatfiles',
                                         description='Every strike of every option contract on the names the hub '
                                                     'watches (DIA, QQQ, liquid-options lists, tracked ETFs), one '
                                                     'Flat Files day at a time: 2 years back, then each new day. '
                                                     'Rows: hub table wh_massive_options_eod.'),
            'options.eod': KeySpec(output_kind='frames', params={'ticker': str}, incremental=True,
                                   default_interval=6 * 3600, path='options/massive_eod/{ticker}',
                                   description='Two years of daily bars for one underlying\'s option chain, near the '
                                               'money first, then wider strikes; each run spends at most '
                                               f'{EOD_CALLS_PER_RUN} calls and picks up where the last stopped. '
                                               'Progress: hub tables wh_massive_eod_*.')}

    def fetch(self, key: str, params: dict, since: datetime | None):
        if key == 'options.flatfiles':
            from hub_services.source_manager.broker import massive_flatfiles as ff
            ff.load_days(self.credentials, date.today())
            return {}
        if key == 'options.eod':
            from hub_services.scanners import options_eod_backfill as eod
            api = eod.Api(self.credentials['api_key'], max_calls=EOD_CALLS_PER_RUN)
            got = eod.work_ticker(api, params['ticker'].upper(), date.today())
            return {contract.replace(':', '_'): bars_frame(rows) for contract, rows in got.items() if rows}
        if key == 'stocks.daily':
            ticker = params['ticker'].upper()
        elif key == 'options.daily':
            ticker = params['contract'].upper()
            if not ticker.startswith('O:'):
                ticker = 'O:' + ticker
        else:
            raise KeyError(f'massive has no key {key!r}')
        return bars_frame(self.aggregates(ticker, since))

    def aggregates(self, ticker: str, since: datetime | None = None, end: date | None = None) -> list[dict]:
        end = end or date.today()
        start = (since.date() - timedelta(days=3)) if since else end - timedelta(days=HISTORY_DAYS)
        url = AGGS.format(ticker=ticker, start=start.isoformat(), end=end.isoformat())
        q = {'adjusted': 'true', 'sort': 'asc', 'limit': 50000, 'apiKey': self.credentials['api_key']}
        from hub_services.scanners import options_eod_backfill as eod     # one shared 5-a-minute pace
        q.pop('apiKey')
        return eod.Api(self.credentials['api_key']).pages(url, q)


def register(registry) -> None:
    registry.register(MassiveConnector.connector_type, MassiveConnector)
