"""Webull OpenAPI market data — one source, four areas (official webull-openapi-python-sdk).

credentials: the encrypted site credential "credential:<id>" (webull:live, owner's broker keys)
  or hub.settings:webull — {app_key, app_secret, endpoint?, token_dir?}; token_dir defaults to
  <datahub site dir>/webull_token (beside the app, so redeploys keep it)
  token_dir holds the SDK's access token (token.txt). Webull issues it after a one-time
  2FA approval in the Webull app (Menu > Messages > OpenAPI Notifications) and it lasts
  15 days; this connector refreshes it on start and once a day, so it never lapses while
  the hub runs. If it does lapse, create a new one by running anything that builds a
  client and approving in the app.

keys (area.key) — the connection mounts under its path_prefix (settings: "webull"):
  stocks.candles   {instrument, data_rate} -> OHLCV, UTC     equity/<instrument>/<rate>
  etfs.candles     {instrument, data_rate} -> OHLCV, UTC     equity/<instrument>/<rate>
  crypto.candles   {instrument: BTCUSD, data_rate}           crypto/<instrument>/<rate>
  options.contracts {ticker} -> listed contracts snapshot     options/<ticker>/contracts
data_rate: M1 M5 M15 M30 H1 H2 H4 D W M. Bars are stamped at bar open; only completed bars.

Plans: stock and ETF bars need Webull's "Stock Quotes" API subscription — without it Webull
answers 403 MARKET_DATA_NOT_SUBSCRIBED and the hook shows that error (no data is invented).
Crypto bars and option contract lists work without it.
"""
from __future__ import annotations

import logging
import os
import threading
import time
from datetime import datetime, timezone

import pandas as pd

from hub_services.source_manager.broker.base import CompositeConnector, KeySpec, SubApi

RATES = {'M1': ('M1', 60), 'M5': ('M5', 300), 'M15': ('M15', 900), 'M30': ('M30', 1800),
         'H1': ('M60', 3600), 'H2': ('M120', 7200), 'H4': ('M240', 14400),
         'D': ('D', 86400), 'W': ('W', 7 * 86400), 'M': ('M', None)}
MAX_BARS = 1200                       # Webull returns at most this many bars per call
# First load pages back through history (full history for M/W/D; intraday as far as Webull
# keeps it). Minute bars aren't loaded further back than they'd be kept (retention).
BACKFILL_PAGES = 40
BACKFILL_DAYS = {'M1': 90}
REFRESH_EVERY = 24 * 3600
PER_SECOND = 1.8                      # Webull market data answers 429 past ~2 requests a second
BATCH_SIZE = 20                       # symbols per batch bar request (Webull's limit)
# <site dir>/webull_token: four levels up from this file is the app folder; its parent is the site.
DEFAULT_TOKEN_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..', '..', '..', 'webull_token'))
_LOCK = threading.Lock()


def quiet_sdk(api) -> None:
    """The SDK's default logging prints request dumps holding the app key and access token
    to stdout and to webull_*_sdk.log in the working directory. Mark its loggers as already
    configured and silence them, so nothing secret reaches a log."""
    api._stream_logger_set = True
    api._file_logger_set = True
    for name in ('webull', 'webull.core', 'webull.data', 'webull.trade'):
        log = logging.getLogger(name)
        log.handlers[:] = [logging.NullHandler()]
        log.setLevel(logging.CRITICAL + 1)
        log.propagate = False


def connect(credentials: dict):
    """(ApiClient, DataClient) built from hub credentials, with the token refreshed. Raises
    if the token is missing or no longer valid."""
    from webull.core.client import ApiClient
    from webull.data.data_client import DataClient
    for k in ('app_key', 'app_secret'):
        if not credentials.get(k):
            raise ValueError(f'webull credentials need {k}')
    credentials = {**credentials, 'token_dir': credentials.get('token_dir') or DEFAULT_TOKEN_DIR}
    endpoint = credentials.get('endpoint') or 'api.webull.com'
    sandbox = 'sandbox' in endpoint             # paper trading: Webull skips 2FA tokens there
    token_file = os.path.join(credentials['token_dir'], 'token.txt')
    if not sandbox and not os.path.exists(token_file):
        raise RuntimeError('no Webull access token yet — approve one in the Webull app first (see module doc)')
    api = ApiClient(credentials['app_key'], credentials['app_secret'], 'us', token_check_duration_seconds=30)
    api.add_endpoint('us', endpoint)
    api.set_token_dir(credentials['token_dir'])
    quiet_sdk(api)
    if not sandbox:
        refresh_token(api, token_file)
    return api, DataClient(api)


def refresh_token(api, token_file: str) -> None:
    """Extend the stored token another 15 days (same token, new expiry)."""
    from webull.core.http.initializer.token.token_operation import TokenOperation
    with open(token_file, encoding='utf-8') as f:
        token = f.readline().strip()
    r = TokenOperation(api).refresh_token(token)
    j = r.json() if r.status_code == 200 else {}
    if j.get('status') != 'NORMAL' or not j.get('token'):
        raise RuntimeError(f'Webull token refresh failed ({r.status_code}): approve a new token in the Webull app')
    with open(token_file, 'w', encoding='utf-8') as f:
        f.write(f"{j['token']}\n{j['expires']}\n{j['status']}\n")


def wb_symbol(symbol: str) -> str:
    """Our ticker -> Webull's: class shares take a space (BRK.B -> "BRK B"; Webull rejects
    BRK.B, BRK/B, BRKB and BRK-B)."""
    return str(symbol).strip().upper().replace('.', ' ')


def our_symbol(symbol: str) -> str:
    """Webull's ticker -> ours (BRK B -> BRK.B)."""
    return str(symbol).strip().upper().replace(' ', '.')


def _body(resp):
    if resp.status_code != 200:
        raise RuntimeError(f'webull {resp.status_code}: {resp.text[:200]}')
    return resp.json()


def bar_rows(body, symbol: str) -> list:
    """Bars for symbol from any of Webull's shapes: [bars], {"result": [bars]},
    [{"symbol", "result": [bars]}] or {"result": [{"symbol", "result": [bars]}]}."""
    if isinstance(body, dict):
        body = body.get('result', [])
    if body and isinstance(body[0], dict) and 'time' in body[0]:
        return body
    for item in body or []:
        if str(item.get('symbol', symbol)).upper() == symbol:
            return item.get('result') or []
    return []


def bars_frame(rows: list[dict], rate: str) -> pd.DataFrame:
    """Webull bar rows (newest first, string values) -> completed OHLCV bars, UTC, ascending."""
    if not rows:
        raise RuntimeError('webull returned no bars')
    df = pd.DataFrame(rows)
    df.index = pd.DatetimeIndex(pd.to_datetime(df.pop('time'), utc=True), name='time')
    df = df.reindex(columns=['open', 'high', 'low', 'close', 'volume']).apply(pd.to_numeric, errors='coerce')
    df = df.astype('float64').sort_index()
    df = df[~df.index.duplicated(keep='last')].dropna(subset=['close'])
    seconds = RATES[rate][1]
    now = pd.Timestamp.now(tz='UTC')
    if seconds:
        done = df.index + pd.Timedelta(seconds=seconds) <= now
    else:
        done = (df.index + pd.offsets.MonthBegin(1)) <= now
    return df[done]


class _CandlesApi(SubApi):
    category = ''
    path = ''
    description = ''

    def keys(self) -> dict[str, KeySpec]:
        interval = lambda p: max(60, min(int(RATES.get(str(p.get('data_rate')).upper(), ('', 86400))[1] or 86400), 6 * 3600))
        return {'candles': KeySpec('frame', {'instrument': str, 'data_rate': str}, incremental=True,
                                   default_interval=interval, description=self.description, path=self.path)}

    @classmethod
    def growth_per_year(cls, key: str, params: dict) -> float | None:
        seconds = RATES.get(str(params.get('data_rate', '')).upper(), ('', None))[1]
        return 12.0 if seconds is None else 365 * 86400 / seconds * (1.0 if cls.category == 'US_CRYPTO' else 0.27)

    def fetch(self, key: str, params: dict, since: datetime | None):
        if key != 'candles':
            raise KeyError(f'webull {self.name} has no key {key!r}')
        rate = str(params['data_rate']).upper()
        if rate not in RATES:
            raise ValueError(f'webull data_rate must be one of {sorted(RATES)}, not {rate!r}')
        symbol, span = wb_symbol(params['instrument']), RATES[rate][0]
        if since is not None:
            count = MAX_BARS
            if RATES[rate][1]:
                count = int(min(MAX_BARS, max(10, (datetime.now(timezone.utc) - since).total_seconds() / RATES[rate][1] + 5)))
            return bars_frame(self.parent.call(lambda d: self._bars(d, symbol, span, count)), rate)
        return bars_frame(self._backfill(symbol, span, rate), rate)

    def _backfill(self, symbol: str, span: str, rate: str) -> list[dict]:
        """Page backwards (end_time) until Webull has nothing older, the page cap, or the
        retention horizon for this rate."""
        floor = None
        if rate in BACKFILL_DAYS:
            floor = pd.Timestamp.now(tz='UTC') - pd.Timedelta(days=BACKFILL_DAYS[rate])
        rows, end, oldest = [], None, None
        for _ in range(BACKFILL_PAGES):
            page = self.parent.call(lambda d: self._bars(d, symbol, span, MAX_BARS, end))
            if not page:
                break
            times = pd.to_datetime([r['time'] for r in page], utc=True)
            if oldest is not None and times.min() >= oldest:
                break                                   # Webull keeps no older bars at this rate
            rows += page
            oldest = times.min()
            if len(page) < MAX_BARS or (floor is not None and oldest <= floor):
                break
            end = int(oldest.timestamp() * 1000) - 1
        if floor is not None:
            rows = [r for r in rows if pd.Timestamp(r['time']).tz_convert('UTC') >= floor]
        return rows

    def _bars(self, data, symbol, timespan, count, end=None):
        kw = {'count': str(count)}
        if end:
            kw['end_time'] = end
        return bar_rows(_body(data.market_data.get_history_bar(symbol, self.category, timespan, **kw)), symbol)


class StocksApi(_CandlesApi):
    name, category, path = 'stocks', 'US_STOCK', 'equity/{instrument}/{data_rate}'
    description = 'Completed OHLCV bars of a US stock, UTC (needs the Stock Quotes subscription).'


class EtfsApi(_CandlesApi):
    name, category, path = 'etfs', 'US_ETF', 'equity/{instrument}/{data_rate}'
    description = 'Completed OHLCV bars of a US ETF, UTC (needs the Stock Quotes subscription).'


class CryptoApi(_CandlesApi):
    name, category, path = 'crypto', 'US_CRYPTO', 'crypto/{instrument}/{data_rate}'
    description = 'Completed OHLCV bars of a coin quoted in USD (BTCUSD, ETHUSD), UTC.'

    def _bars(self, data, symbol, timespan, count, end=None):
        kw = {'count': str(count)}
        if end:
            kw['end_time'] = end
        return bar_rows(_body(data.crypto_market_data.get_crypto_history_bar(symbol, self.category, timespan, **kw)), symbol)


class OptionsApi(SubApi):
    name = 'options'

    def keys(self) -> dict[str, KeySpec]:
        return {'contracts': KeySpec('frames', {'ticker': str}, incremental=False, default_interval=24 * 3600,
                                     description='Listed option contracts per expiry: strike, type, multiplier '
                                                 '(record mode keeps one snapshot per run).',
                                     path='options/{ticker}/contracts')}

    def fetch(self, key: str, params: dict, since: datetime | None):
        if key != 'contracts':
            raise KeyError(f'webull options has no key {key!r}')
        rows = self.parent.call(lambda d: self._all_contracts(d, params['ticker'].upper()))
        fetched = pd.Timestamp(datetime.now(timezone.utc)).floor('s')
        out = {}
        df = pd.DataFrame(rows)
        if df.empty or 'expiration_date' not in df:
            raise RuntimeError(f"webull lists no option contracts for {params['ticker']}")
        for exp, part in df.groupby('expiration_date'):
            sides = {}
            for side, code in (('calls', 'CALL'), ('puts', 'PUT')):
                p = part[part.get('option_type', pd.Series(dtype=str)).astype(str).str.upper().str.startswith(code)]
                if p.empty:
                    continue
                f = pd.DataFrame({'strike': pd.to_numeric(p.get('strike_price'), errors='coerce'),
                                  'multiplier': pd.to_numeric(p.get('multiplier', 100), errors='coerce'),
                                  'tradable': (p.get('tradable_status', '').astype(str) == 'OC').astype('float64')})
                f = f.dropna(subset=['strike']).sort_values('strike', kind='stable').reset_index(drop=True).astype('float64')
                f.index = pd.DatetimeIndex(fetched + pd.to_timedelta(range(len(f)), unit='us'), name='fetched')
                sides[side] = f
            if sides:
                out[str(exp)] = sides
        if not out:
            raise RuntimeError(f"webull option contracts for {params['ticker']} had no strikes")
        return out

    @staticmethod
    def _all_contracts(data, ticker):
        rows, last = [], None
        for _ in range(60):                                   # pages of 500
            kw = {'underlying_symbols': ticker, 'page_size': 500}
            if last:
                kw['last_instrument_id'] = last
            page = _body(data.instrument.get_option_contracts(**kw))
            page = page if isinstance(page, list) else page.get('data', [])
            rows += page
            if len(page) < 500:
                break
            last = page[-1].get('instrument_id')
        return rows


class WebullConnector(CompositeConnector):
    connector_type = 'webull'
    sub_apis = (StocksApi, EtfsApi, CryptoApi, OptionsApi)

    def __init__(self, credentials: dict) -> None:
        super().__init__(credentials)
        self._data = None
        self._refreshed = 0.0
        self._last_call = 0.0

    def call(self, fn):
        """Run fn(DataClient) one request at a time, at most PER_SECOND a second (Webull answers
        429 past ~2/s), connecting and refreshing the token as needed; after a 429 it waits
        10 s, 20 s, then 40 s before giving up."""
        with _LOCK:
            if self._data is None or time.time() - self._refreshed > REFRESH_EVERY:
                _, self._data = connect(self.credentials)
                self._refreshed = time.time()
            for wait in (10, 20, 40, None):
                gap = 1.0 / PER_SECOND - (time.time() - self._last_call)
                if gap > 0:
                    time.sleep(gap)
                self._last_call = time.time()
                try:
                    return fn(self._data)
                except Exception as exc:
                    if wait is None or not ('429' in str(exc) or 'TOO_MANY' in str(exc).upper()):
                        raise
                    time.sleep(wait)

    def batch_bars(self, area: str, symbols: list[str], rate: str, count: int) -> dict[str, pd.DataFrame]:
        """Completed bars for up to BATCH_SIZE symbols of one area in one request:
        {symbol: frame}. Used by the watchlist to keep many hooks current cheaply."""
        rate = rate.upper()
        cat = {a.name: a.category for a in self.sub_apis if hasattr(a, 'category')}[area]
        syms = [wb_symbol(x) for x in symbols][:BATCH_SIZE]
        body = self.call(lambda d: _body(d.market_data.get_batch_history_bar(
            syms, cat, RATES[rate][0], count=str(int(max(1, min(count, MAX_BARS)))))))
        items = body.get('result', body) if isinstance(body, dict) else body
        out = {}
        for item in items or []:
            sym = our_symbol(item.get('symbol', ''))
            rows = item.get('result') or []
            if sym and rows:
                try:
                    out[sym] = bars_frame(rows, rate)
                except RuntimeError:
                    continue
        return out

def register(registry) -> None:
    registry.register('webull', WebullConnector)
