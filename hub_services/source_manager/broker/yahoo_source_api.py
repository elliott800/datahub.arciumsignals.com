"""Yahoo Finance via yfinance — one source, five areas. No key.
Unofficial: Yahoo can change or throttle it, and its terms limit use to personal
research. Calls are serialized, spaced, and retried after a rate limit.

credentials: none
keys (area.key):
  stocks.candles       {instrument, data_rate: D|W|M} -> adjusted OHLCV, UTC        data/equity/<instrument>/<rate>
  stocks.fundamentals  {ticker} -> frames income / balance / cashflow, quarterly     data/fundamentals/<ticker>
  stocks.valuation     {ticker} -> one row per fetch of key ratios                  data/valuation/<ticker>
  stocks.earnings      {ticker} -> frames announcements (estimate, actual, surprise at each announcement, ~25 years)
                       and trend (one snapshot per fetch of the EPS consensus for this and next quarter, now and
                       7/30/60/90 days ago, and the next announcement date)          data/earnings/<ticker>
  etfs.candles         {instrument, data_rate} -> adjusted OHLCV (SPY, QQQ, GLD ...) data/equity/<instrument>/<rate>
  fx.candles           {instrument: EUR_USD, data_rate} -> OHLC, UTC                 data/yahoo_fx/<instrument>/<rate>
  crypto.candles       {instrument: BTC-USD, data_rate} -> OHLCV, UTC                data/crypto/<instrument>/<rate>
  options.chain        {ticker, expiries: n nearest | "all"} -> snapshot of the chain   data/options/<ticker>/<expiries>
                       frames: spot, and per expiry date calls / puts (record mode: one snapshot per run)

Candle keys are named "candles" in every area so each area is read
on its own (yahoo.stocks, yahoo.crypto, ...). Stocks and ETFs share data/equity/,
as they did before the areas were split, so stored paths didn't move.

Point-in-time: Yahoo gives no filing dates, so statement rows are stamped at period
end + 45 days (the 10-Q deadline; large filers usually file within 40) with
`period` = period end. Valuation rows and option snapshots are stamped when fetched.
Bars are stamped at bar open, the same convention as OANDA candles.

Adjusted prices: a split or dividend after a bar was stored rescales Yahoo's
history but stored bars are never rewritten. Candles compare the overlapping bar
they re-fetch with what Yahoo sent before and raise if they disagree by more than
0.5% so the hook shows an error instead of a silent jump.
"""
from __future__ import annotations

import threading
import time
from datetime import datetime, timedelta, timezone

import pandas as pd
import yfinance as yf

from hub_services.source_manager.broker.base import CompositeConnector, KeySpec, SubApi, point_in_time

RATES = {'D': '1d', 'W': '1wk', 'M': '1mo'}
FIRST_LOAD = 'max'          # full history on a hook's first run
STATEMENT_LAG = pd.Timedelta(days=45)
VALUATION_FIELDS = ['marketCap', 'enterpriseValue', 'trailingPE', 'forwardPE', 'priceToBook',
                    'priceToSalesTrailing12Months', 'enterpriseToEbitda', 'beta', 'dividendYield',
                    'profitMargins', 'returnOnEquity', 'debtToEquity', 'shortPercentOfFloat',
                    'sharesOutstanding', 'heldPercentInstitutions']
TREND_PERIODS = {'0q': '0q', '+1q': '1q', '0y': '0y', '+1y': '1y'}
TREND_AGES = {'current': '', '7daysAgo': '_7d', '30daysAgo': '_30d', '60daysAgo': '_60d', '90daysAgo': '_90d'}
OPTION_FIELDS = ['strike', 'lastPrice', 'bid', 'ask', 'change', 'percentChange', 'volume', 'openInterest',
                 'impliedVolatility', 'inTheMoney']
# ETFs that were stored under the old single "candles" key (see renamed_key).
KNOWN_ETFS = {'SPY', 'QQQ', 'DIA', 'IWM', 'EFA', 'EEM', 'TLT', 'IEF', 'LQD', 'HYG', 'GLD', 'SLV', 'USO', 'UUP',
              'FXE', 'FXY', 'VNQ', 'XLK', 'XLF', 'XLE', 'XLV', 'XLI', 'XLY', 'XLP', 'XLU', 'XLB', 'XLRE'}
_LOCK = threading.Lock()
_SPACING = 0.6
_RETRY_WAITS = (5, 20)      # seconds to wait after a rate limit or an empty answer before trying again


def _call(fn, empty_ok: bool = False):
    """One Yahoo request at a time, spaced; retried after a rate limit (or an empty answer,
    which is how Yahoo often signals one)."""
    for attempt in range(len(_RETRY_WAITS) + 1):
        with _LOCK:
            try:
                out = fn()
                limited = False
            except Exception as exc:
                if type(exc).__name__ != 'YFRateLimitError' or attempt == len(_RETRY_WAITS):
                    raise
                out, limited = None, True
            finally:
                time.sleep(_SPACING)
        empty = out is None or (isinstance(out, (pd.DataFrame, pd.Series)) and out.empty)
        if not limited and (empty_ok or not empty):
            return out
        if attempt < len(_RETRY_WAITS):
            time.sleep(_RETRY_WAITS[attempt])
    return out


def _period_end(ts: pd.Timestamp, rate: str) -> pd.Timestamp:
    if rate == 'D':
        return ts + pd.Timedelta(days=1)
    if rate == 'W':
        return ts + pd.Timedelta(days=7)
    return ts + pd.offsets.MonthBegin(1)


def _rate_interval(p: dict) -> int:
    return {'D': 6, 'W': 12, 'M': 24}.get(str(p.get('data_rate', 'D')).upper(), 24) * 3600


class _CandlesApi(SubApi):
    """Completed D/W/M bars for one instrument. Areas differ in the Yahoo symbol, the
    path and how many bars a year they make."""
    path = ''
    description = ''
    bars_per_year = {'D': 252.0, 'W': 52.18, 'M': 12.0}

    def __init__(self, parent) -> None:
        super().__init__(parent)
        self._last_close: dict[tuple[str, str], tuple[pd.Timestamp, float]] = {}

    def symbol(self, instrument: str) -> str:
        return instrument

    def keys(self) -> dict[str, KeySpec]:
        return {'candles': KeySpec('frame', {'instrument': str, 'data_rate': str}, incremental=True,
                                   default_interval=_rate_interval, description=self.description, path=self.path)}

    @classmethod
    def growth_per_year(cls, key: str, params: dict) -> float | None:
        return cls.bars_per_year.get(str(params.get('data_rate', '')).upper()) if key == 'candles' else None

    def fetch(self, key: str, params: dict, since: datetime | None):
        if key != 'candles':
            raise KeyError(f'yahoo {self.name} has no key {key!r}')
        return self._candles(params['instrument'], str(params['data_rate']).upper(), since)

    def _candles(self, instrument: str, rate: str, since: datetime | None) -> pd.DataFrame:
        if rate not in RATES:
            raise ValueError(f'yahoo candles support data_rate D, W or M, not {rate!r}')
        symbol = self.symbol(instrument)
        t = yf.Ticker(symbol)
        if since is None:
            df = _call(lambda: t.history(period=FIRST_LOAD, interval=RATES[rate], auto_adjust=True, actions=False))
        else:
            start = (since - timedelta(days=40 if rate == 'M' else 10)).strftime('%Y-%m-%d')
            df = _call(lambda: t.history(start=start, interval=RATES[rate], auto_adjust=True, actions=False))
        if df is None or df.empty:
            raise RuntimeError(f'yahoo returned no {rate} bars for {symbol}')
        df = df.rename(columns=str.lower)
        df = df.reindex(columns=['open', 'high', 'low', 'close', 'volume']).astype('float64')
        idx = df.index if df.index.tz is not None else df.index.tz_localize('America/New_York')
        df.index = pd.DatetimeIndex(idx.tz_convert('UTC'), name='time')
        now = pd.Timestamp.now(tz='UTC')
        df = df[[_period_end(ts, rate) <= now for ts in df.index]]       # completed bars only
        df = df[~df.index.duplicated(keep='last')].dropna(subset=['close'])
        self._check_adjustment(symbol, rate, df)
        return df

    def _check_adjustment(self, symbol: str, rate: str, df: pd.DataFrame) -> None:
        key = (symbol, rate)
        prev = self._last_close.get(key)
        if prev is not None and prev[0] in df.index:
            now_close = float(df.loc[prev[0], 'close'])
            if prev[1] and abs(now_close / prev[1] - 1) > 0.005:
                self._last_close.pop(key, None)
                raise RuntimeError(f'{symbol} {rate}: Yahoo re-adjusted history ({prev[1]:.4f} -> {now_close:.4f} '
                                   f'at {prev[0].date()}), likely a split/dividend; stored bars are now on the '
                                   f'old basis — remove and re-add this hook to reload')
        if len(df):
            self._last_close[key] = (df.index[-1], float(df['close'].iloc[-1]))


class StocksApi(_CandlesApi):
    name = 'stocks'
    path = 'equity/{instrument}/{data_rate}'
    description = 'Completed split- and dividend-adjusted OHLCV bars (D, W or M) of a stock, UTC.'

    def keys(self) -> dict[str, KeySpec]:
        return {
            **super().keys(),
            'fundamentals': KeySpec('frames', {'ticker': str}, incremental=False, default_interval=24 * 3600,
                                    description='Quarterly income, balance sheet and cash flow.',
                                    path='fundamentals/{ticker}'),
            'valuation': KeySpec('frame', {'ticker': str}, incremental=False, default_interval=24 * 3600,
                                 description='Daily snapshot of key valuation ratios.',
                                 path='valuation/{ticker}'),
            'earnings': KeySpec('frames', {'ticker': str}, incremental=False, default_interval=24 * 3600,
                                description='EPS estimate, reported EPS and surprise at each announcement (about 25 '
                                            'years), and a daily snapshot of the consensus for this and next quarter '
                                            '(now and 7/30/60/90 days ago) with the next announcement date.',
                                path='earnings/{ticker}'),
        }

    @classmethod
    def growth_per_year(cls, key: str, params: dict) -> float | None:
        if key == 'earnings':
            return 365.0        # a trend field: one snapshot a day (announcement fields add 4 a year)
        return 365.0 if key == 'valuation' else super().growth_per_year(key, params)

    def fetch(self, key: str, params: dict, since: datetime | None):
        if key == 'fundamentals':
            return self._fundamentals(params['ticker'])
        if key == 'valuation':
            return self._valuation(params['ticker'])
        if key == 'earnings':
            return self._earnings(params['ticker'].upper())
        return super().fetch(key, params, since)

    def _earnings(self, symbol: str) -> dict[str, pd.DataFrame]:
        t = yf.Ticker(symbol)
        dates = _call(lambda: t.get_earnings_dates(limit=100), empty_ok=True)
        trend = _call(lambda: t.eps_trend, empty_ok=True)
        est = _call(lambda: t.earnings_estimate, empty_ok=True)
        return earnings_frames(dates, trend, est, pd.Timestamp.now(tz='UTC'), symbol)

    def _fundamentals(self, symbol: str) -> dict[str, pd.DataFrame]:
        t = yf.Ticker(symbol)
        out = {}
        for part, attr in (('income', 'quarterly_income_stmt'), ('balance', 'quarterly_balance_sheet'),
                           ('cashflow', 'quarterly_cashflow')):
            raw = _call(lambda: getattr(t, attr), empty_ok=True)
            if raw is None or raw.empty:
                continue
            df = raw.T.apply(pd.to_numeric, errors='coerce').astype('float64')
            period_end = pd.to_datetime(df.index).tz_localize('UTC')
            df = df.loc[~period_end.duplicated(keep='last'), df.notna().any()]
            period_end = pd.Series(period_end[~period_end.duplicated(keep='last')])
            if not df.empty:
                # Seen earlier than the lag (fast filer)? Then it was public by now.
                available = (period_end + STATEMENT_LAG).clip(upper=pd.Timestamp.now(tz='UTC').floor('min'))
                out[part] = point_in_time(available, period_end, df.reset_index(drop=True))
        if not out:
            raise RuntimeError(f'yahoo returned no statements for {symbol}')
        return out

    def _valuation(self, symbol: str) -> pd.DataFrame:
        info = _call(lambda: yf.Ticker(symbol).info) or {}
        row = {f: float(info[f]) for f in VALUATION_FIELDS
               if isinstance(info.get(f), (int, float)) and not isinstance(info.get(f), bool)}
        if not row:
            raise RuntimeError(f'yahoo returned no valuation fields for {symbol}')
        fetched = pd.Timestamp(datetime.now(timezone.utc)).floor('min')
        return pd.DataFrame([row], index=pd.DatetimeIndex([fetched], name='available'))


def earnings_frames(dates, trend, est, now: pd.Timestamp, symbol: str = '') -> dict[str, pd.DataFrame]:
    """Yahoo's earnings dates / EPS trend / estimate tables -> the announcements and trend frames (pure, tested)."""
    out: dict[str, pd.DataFrame] = {}
    next_ann = None
    if dates is not None and not dates.empty:
        d = dates.rename(columns={'EPS Estimate': 'eps_estimate', 'Reported EPS': 'eps_actual',
                                  'Surprise(%)': 'surprise_pct'})
        d = d.reindex(columns=['eps_estimate', 'eps_actual', 'surprise_pct']).apply(pd.to_numeric, errors='coerce')
        idx = pd.DatetimeIndex(pd.to_datetime(d.index))
        idx = idx.tz_convert('UTC') if idx.tz is not None else idx.tz_localize('America/New_York').tz_convert('UTC')
        d.index = pd.DatetimeIndex(idx, name='announced')
        d = d.astype('float64').sort_index()
        upcoming = d.index[d.index > now]
        next_ann = upcoming.min() if len(upcoming) else None
        past = d[(d.index <= now) & d['eps_actual'].notna()]
        past = past[~past.index.duplicated(keep='last')]
        if not past.empty:
            out['announcements'] = past
    row: dict[str, float] = {}
    if trend is not None and not trend.empty:
        for per, tag in TREND_PERIODS.items():
            if per in trend.index:
                for col, suf in TREND_AGES.items():
                    v = pd.to_numeric(trend.loc[per].get(col), errors='coerce')
                    if pd.notna(v):
                        row[f'eps_{tag}{suf}'] = float(v)
    if est is not None and not est.empty and 'numberOfAnalysts' in est:
        for per, tag in (('0q', '0q'), ('+1q', '1q')):
            if per in est.index and pd.notna(pd.to_numeric(est.loc[per, 'numberOfAnalysts'], errors='coerce')):
                row[f'analysts_{tag}'] = float(est.loc[per, 'numberOfAnalysts'])
    if row:
        if next_ann is not None:
            row['next_announcement'] = (next_ann - pd.Timestamp(0, tz='UTC')).total_seconds()
        out['trend'] = pd.DataFrame([row], index=pd.DatetimeIndex([now.floor('min')], name='fetched')).astype('float64')
    if not out:
        raise RuntimeError(f'yahoo returned no earnings dates or estimates for {symbol}')
    return out


class EtfsApi(_CandlesApi):
    name = 'etfs'
    path = 'equity/{instrument}/{data_rate}'
    description = 'Completed adjusted OHLCV bars (D, W or M) of an ETF (SPY, QQQ, GLD, ...), UTC.'


class FxApi(_CandlesApi):
    name = 'fx'
    path = 'yahoo_fx/{instrument}/{data_rate}'      # OANDA owns data/fx/
    description = 'Completed OHLC bars (D, W or M) of a currency pair named like OANDA (EUR_USD), UTC.'
    bars_per_year = {'D': 260.0, 'W': 52.18, 'M': 12.0}

    def symbol(self, instrument: str) -> str:
        base, _, quote = instrument.upper().partition('_')
        if len(base) != 3 or len(quote) != 3:
            raise ValueError(f'currency pair must look like EUR_USD, not {instrument!r}')
        return f'{base}{quote}=X'


class CryptoApi(_CandlesApi):
    name = 'crypto'
    path = 'crypto/{instrument}/{data_rate}'
    description = 'Completed OHLCV bars (D, W or M) of a coin in a currency (BTC-USD, ETH-USD), UTC.'
    bars_per_year = {'D': 365.0, 'W': 52.18, 'M': 12.0}

    def symbol(self, instrument: str) -> str:
        if '-' not in instrument:
            raise ValueError(f'crypto instrument must look like BTC-USD, not {instrument!r}')
        return instrument.upper()


def expiry_window(expiries: list[str], min_days: int | None, max_days: int | None, today=None) -> list[str]:
    """The expiries (YYYY-MM-DD) min_days to max_days after today, New York time (pure, tested)."""
    if min_days is None and max_days is None:
        return expiries
    from zoneinfo import ZoneInfo
    today = today or datetime.now(ZoneInfo('America/New_York')).date()
    out = []
    for e in expiries:
        days = (datetime.strptime(e, '%Y-%m-%d').date() - today).days
        if (min_days is None or days >= min_days) and (max_days is None or days <= max_days):
            out.append(e)
    return out


def near_strikes(df: pd.DataFrame, spot: float, n: int) -> pd.DataFrame:
    """The rows of the n strikes below spot and the n at or above it (pure, tested)."""
    levels = sorted(set(df['strike'].dropna()))
    below = [k for k in levels if k < spot][-n:]
    above = [k for k in levels if k >= spot][:n]
    return df[df['strike'].isin(set(below) | set(above))]


class OptionsApi(SubApi):
    name = 'options'

    def keys(self) -> dict[str, KeySpec]:
        return {'chain': KeySpec('frames', {'ticker': str, 'expiries': (int, str)}, incremental=False,
                                 optional={'moneyness': (int, float), 'session': str, 'min_days': int,
                                           'max_days': int, 'strikes': int},
                                 default_interval=24 * 3600,
                                 description='Snapshot of the option chain for the nearest N expiries (or "all", or '
                                             '"eod": every expiry, kept apart from "all" for end-of-day chains): '
                                             'spot, then calls / puts per expiry date. Optional: min_days / '
                                             'max_days (expiries that many days out), strikes (that many '
                                             'strikes below and above spot), moneyness (within +-x of spot).',
                                 path='options/{ticker}/{expiries}')}

    def fetch(self, key: str, params: dict, since: datetime | None):
        if key != 'chain':
            raise KeyError(f'yahoo options has no key {key!r}')
        e = params['expiries']
        n = None if str(e).lower() in ('all', 'eod') else max(1, min(int(e), 12))   # eod: every expiry, own path
        return self._chain(params['ticker'].upper(), n, params.get('moneyness'), params.get('min_days'),
                           params.get('max_days'), params.get('strikes'))

    def _chain(self, symbol: str, n: int | None, moneyness: float | None = None, min_days: int | None = None,
               max_days: int | None = None, strikes: int | None = None) -> dict:
        """Spot plus calls and puts for the nearest n expiries (every expiry when n is None), optionally only the
        expiries min_days to max_days out and the `strikes` strikes either side of spot."""
        t = yf.Ticker(symbol)
        expiries = expiry_window(list(_call(lambda: t.options) or ()), min_days, max_days)[:n]
        if not expiries:
            raise RuntimeError(f'yahoo lists no option expiries for {symbol}'
                               + (f' {min_days}-{max_days} days out' if min_days or max_days else ''))
        fetched = pd.Timestamp(datetime.now(timezone.utc)).floor('s')
        hist = _call(lambda: t.history(period='5d', interval='1d', auto_adjust=False, actions=False))
        closes = hist['Close'].dropna() if hist is not None and not hist.empty else pd.Series(dtype=float)
        if closes.empty:      # a holiday or pre-open run lists today with no close: use the last real one
            raise RuntimeError(f'yahoo returned no price for {symbol}')
        out: dict = {'spot': pd.DataFrame({'close': [float(closes.iloc[-1])]},
                                          index=pd.DatetimeIndex([fetched], name='fetched'))}
        for exp in expiries:
            chain = _call(lambda: t.option_chain(exp))
            sides = {}
            for side, raw in (('calls', chain.calls), ('puts', chain.puts)):
                if raw is None or raw.empty:
                    continue
                df = raw.reindex(columns=OPTION_FIELDS).apply(pd.to_numeric, errors='coerce').astype('float64')
                if moneyness:                       # only strikes within +-moneyness of spot
                    spot = out['spot']['close'].iloc[0]
                    df = df[(df['strike'] - spot).abs() <= float(moneyness) * spot]
                    if df.empty:
                        continue
                if strikes:                         # only the `strikes` strikes below and above spot
                    df = near_strikes(df, out['spot']['close'].iloc[0], int(strikes))
                    if df.empty:
                        continue
                df = df.sort_values('strike', kind='stable').reset_index(drop=True)
                # One snapshot, one row per strike: stamped at fetch time, a microsecond apart so time stays unique.
                df.index = pd.DatetimeIndex(fetched + pd.to_timedelta(range(len(df)), unit='us'), name='fetched')
                sides[side] = df
            if sides:
                out[exp] = sides
        if len(out) == 1:
            raise RuntimeError(f'yahoo returned empty option chains for {symbol}')
        return out


class BreadthApi(SubApi):
    """Market breadth: the share of an index's current members whose weekly close is above its N-week average.
    Members come from the fund's daily holdings file (State Street: SPY for the S&P 500); prices are Yahoo weekly
    closes. Current members only, so older weeks carry survivorship bias. Each week is stamped at its Friday close."""
    name = 'breadth'

    def keys(self) -> dict[str, KeySpec]:
        return {'above_ma': KeySpec('frame', {'index': str, 'weeks': int}, incremental=False, default_interval=24 * 3600,
                                    description='Share (%) of an index fund members above their N-week average (weekly).',
                                    path='breadth/{index}/above_{weeks}w'),
                'new_highs_lows': KeySpec('frame', {'index': str, 'weeks': int}, incremental=False,
                                          default_interval=24 * 3600,
                                          description='Members of an index fund closing the week at an N-week high or '
                                                      'low (weekly): value = highs - lows, with highs, lows and members.',
                                          path='breadth/{index}/highs_lows_{weeks}w')}

    @classmethod
    def growth_per_year(cls, key: str, params: dict) -> float | None:
        return 52.18                                    # one row a week

    def fetch(self, key: str, params: dict, since: datetime | None):
        if key == 'new_highs_lows':
            px = self._weekly_closes(str(params['index']).upper())
            return highs_lows(px, int(params['weeks']))
        if key != 'above_ma':
            raise KeyError(f'yahoo breadth has no key {key!r}')
        fund, n = str(params['index']).upper(), int(params['weeks'])
        px = self._weekly_closes(fund)
        return above_ma(px, n)

    @staticmethod
    def _weekly_closes(fund: str) -> pd.DataFrame:
        """Ten years of weekly closes of the fund's current members, completed weeks only."""
        from hub_services.source_manager.broker.holdings_source_api import SsgaApi
        members = SsgaApi.__new__(SsgaApi).holdings(fund)
        tickers = sorted({str(t).strip().upper().replace('.', '-').replace(' ', '-') for t in members['ticker'] if str(t).strip()})
        if len(tickers) < 50:
            raise RuntimeError(f'{fund} holdings gave only {len(tickers)} members')
        closes = []
        for i in range(0, len(tickers), 100):
            batch = tickers[i:i + 100]
            df = _call(lambda: yf.download(batch, period='10y', interval='1wk', auto_adjust=True, progress=False,
                                           threads=True, group_by='column'))
            if df is not None and not df.empty:
                c = df['Close'] if isinstance(df.columns, pd.MultiIndex) else df[['Close']].rename(columns={'Close': batch[0]})
                closes.append(c)
        if not closes:
            raise RuntimeError('yahoo returned no weekly prices for the members')
        px = pd.concat(closes, axis=1).sort_index()
        px = px.loc[:, ~px.columns.duplicated()]
        if len(px) > 1:                                 # drop the week still in progress
            px = px[px.index < pd.Timestamp.now(tz=px.index.tz).normalize() - pd.Timedelta(days=px.index[-1].weekday())]
        return px


def _week_close_stamp(index) -> pd.Series:
    """A weekly bar (stamped Monday) is known at its Friday close, 21:00 UTC."""
    week_end = pd.Series(pd.to_datetime(index).tz_localize(None) + pd.Timedelta(days=4)).dt.tz_localize('UTC')
    return week_end


def highs_lows(px: pd.DataFrame, n: int) -> pd.DataFrame:
    """Per week, how many members closed at their n-week closing high (or low), the current week included (pure,
    tested). Only weeks where at least half the members have n weeks of history count."""
    hi = px.rolling(n, min_periods=n).max()
    lo = px.rolling(n, min_periods=n).min()
    valid = hi.notna() & px.notna()
    highs = ((px >= hi) & valid).sum(axis=1)
    lows = ((px <= lo) & valid).sum(axis=1)
    members = valid.sum(axis=1)
    keep = members >= max(50, px.shape[1] // 2)
    week_end = _week_close_stamp(px.index[keep])
    frame = pd.DataFrame({'value': (highs - lows)[keep].to_numpy(), 'highs': highs[keep].to_numpy(),
                          'lows': lows[keep].to_numpy(), 'members': members[keep].to_numpy()}).astype('float64')
    return point_in_time(week_end + pd.Timedelta(hours=21), week_end, frame)


def above_ma(px: pd.DataFrame, n: int) -> pd.DataFrame:
    tickers = list(px.columns)
    ma = px.rolling(n, min_periods=n).mean()
    valid = ma.notna() & px.notna()
    share = ((px > ma) & valid).sum(axis=1) / valid.sum(axis=1).where(lambda v: v > 0)
    share = (share * 100).dropna()
    share = share[valid.sum(axis=1).reindex(share.index) >= max(50, len(tickers) // 2)]
    week_end = _week_close_stamp(share.index)
    frame = pd.DataFrame({'value': share.to_numpy().astype('float64'), 'members': valid.sum(axis=1).reindex(share.index).to_numpy().astype('float64')})
    return point_in_time(week_end + pd.Timedelta(hours=21), week_end, frame)


class YahooConnector(CompositeConnector):
    connector_type = 'yahoo'
    sub_apis = (StocksApi, EtfsApi, FxApi, CryptoApi, OptionsApi, BreadthApi)

    @classmethod
    def renamed_key(cls, key: str, params: dict) -> str | None:
        """Keys from before the areas were split: candles / fundamentals / valuation."""
        if key == 'candles':
            return 'etfs.candles' if str(params.get('instrument', '')).upper() in KNOWN_ETFS else 'stocks.candles'
        if key in ('fundamentals', 'valuation'):
            return f'stocks.{key}'
        return None


def register(registry) -> None:
    registry.register('yahoo', YahooConnector)
