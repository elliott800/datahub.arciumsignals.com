"""OANDA connector for the source catalog.

Deliberately NOT the seed's OandaSourceApi: that class swallows every error in
_get_candle_history() and returns a synthetic random walk, which a warehouse
would silently store as real bars. This connector raises instead, and uses
OANDA's native `from` parameter for exact incremental fetches.
"""
from __future__ import annotations

from datetime import datetime, timezone

import pandas as pd
from oandapyV20 import API
import oandapyV20.endpoints.instruments as oanda_instruments

from hub_services.source_manager.broker.base import KeySpec, SourceConnector
from hub_services.source_manager.rate_plan import ALL_DATA_RATES, default_interval_seconds, fx_bars_per_year

MAX_COUNT = 5000
CANDLE_COLUMNS = ['open', 'high', 'low', 'close', 'volume']
# OANDA publishes order and position books every 20 minutes, for its major pairs only.
BOOK_SECONDS = 1200
BOOK_WINDOW = 0.03   # keep buckets within +/-3% of the snapshot price (the rest are empty or far away)


def _rfc3339(dt: datetime) -> str:
    if dt.tzinfo is None:
        raise ValueError('since must be timezone-aware')
    return dt.astimezone(timezone.utc).strftime('%Y-%m-%dT%H:%M:%S.%fZ')


class OandaConnector(SourceConnector):
    connector_type = 'oanda'

    def __init__(self, credentials: dict) -> None:
        super().__init__(credentials)
        token = self.credentials.get('api_key')
        if not token:
            raise ValueError('oanda credentials need api_key')
        base_url = self.credentials.get('base_url', '')
        environment = 'live' if 'fxtrade' in base_url else 'practice'
        self._api = API(access_token=token, environment=environment,
                        request_params={'timeout': 20})

    def keys(self) -> dict[str, KeySpec]:
        interval = lambda p: default_interval_seconds(p['data_rate'])
        return {
            'candles': KeySpec(
                output_kind='frame',
                params={'instrument': str, 'data_rate': str},
                incremental=True,
                default_interval=interval,
                description='Completed mid OHLCV bars, UTC-indexed.',
                path='fx/{instrument}/{data_rate}',
            ),
            'orderbook': KeySpec(
                output_kind='frame',
                params={'instrument': str},
                incremental=True,
                default_interval=lambda p: BOOK_SECONDS,
                description='Order book snapshots: % of open orders per price bucket (long, short).',
                path='fx/{instrument}/orderbook',
            ),
            'positionbook': KeySpec(
                output_kind='frame',
                params={'instrument': str},
                incremental=True,
                default_interval=lambda p: BOOK_SECONDS,
                description='Position book snapshots: % of open positions per price bucket (long, short).',
                path='fx/{instrument}/positionbook',
            ),
        }

    @classmethod
    def growth_per_year(cls, key: str, params: dict) -> float | None:
        if key == 'candles':
            return fx_bars_per_year(params['data_rate'])
        if key in ('orderbook', 'positionbook'):
            return fx_bars_per_year('M1') / 20
        return None

    def fetch(self, key: str, params: dict, since: datetime | None):
        if key == 'candles':
            return self._candles(params['instrument'], params['data_rate'], since)
        if key in ('orderbook', 'positionbook'):
            return self._book(key, params['instrument'], since)
        raise KeyError(f'oanda has no key {key!r}')

    def _candles(self, instrument: str, data_rate: str, since: datetime | None) -> pd.DataFrame:
        rate = str(data_rate).upper()
        if rate not in ALL_DATA_RATES:
            raise ValueError(f'unsupported data_rate {data_rate!r}')
        query = {'granularity': rate, 'price': 'M', 'count': MAX_COUNT}
        if since is not None:
            query['from'] = _rfc3339(since)
        req = oanda_instruments.InstrumentsCandles(instrument=instrument, params=query)
        resp = self._api.request(req)
        rows, times = [], []
        for c in resp.get('candles', []):
            if not c.get('complete') or 'mid' not in c:
                continue
            m = c['mid']
            times.append(c['time'])
            rows.append([float(m['o']), float(m['h']), float(m['l']), float(m['c']),
                         float(c.get('volume', 0))])
        index = pd.DatetimeIndex(pd.to_datetime(times, utc=True), name='time')
        return pd.DataFrame(rows, columns=CANDLE_COLUMNS, index=index)

    def _book(self, key: str, instrument: str, since: datetime | None) -> pd.DataFrame:
        """The latest snapshot as one row: price, bucket width and the buckets near the price as
        [[bucket price, long %, short %], ...]. Empty when it isn't newer than `since`."""
        if key == 'orderbook':
            book = self._api.request(oanda_instruments.InstrumentsOrderBook(instrument))['orderBook']
        else:
            book = self._api.request(oanda_instruments.InstrumentsPositionBook(instrument))['positionBook']
        t = pd.Timestamp(book['time'])
        cols = ['price', 'bucket_width', 'buckets']
        empty = pd.DataFrame(columns=cols, index=pd.DatetimeIndex([], tz='UTC', name='time'))
        if since is not None and t <= pd.Timestamp(since):
            return empty
        price = float(book['price'])
        lo, hi = price * (1 - BOOK_WINDOW), price * (1 + BOOK_WINDOW)
        buckets = [[float(b['price']), float(b['longCountPercent']), float(b['shortCountPercent'])]
                   for b in book['buckets'] if lo <= float(b['price']) <= hi]
        return pd.DataFrame([[price, float(book['bucketWidth']), buckets]], columns=cols,
                            index=pd.DatetimeIndex([t], name='time'))


def register(registry) -> None:
    registry.register('oanda', OandaConnector)
