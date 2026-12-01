"""Cboe options market statistics: the daily put/call ratios. No key.

credentials: none        key: putcall {ratio: total | equity | index | etp | vix} -> DataFrame [value, period]

Sources:
  daily     https://cdn.cboe.com/data/us/options/market_statistics/daily/<YYYY-MM-DD>_daily_options  (JSON; the
            "ratios" list: TOTAL, INDEX, EXCHANGE TRADED PRODUCTS, EQUITY and VIX PUT/CALL RATIO). Weekends and
            holidays answer 403.
  history   https://cdn.cboe.com/resources/options/volume_and_call_put_ratios/<ratio>pc.csv (totalpc, equitypc,
            indexpc, etppc: Nov 2006 to Oct 4 2019; vixpc from Feb 2006), used for each ratio's first run; the daily
            JSON fills in from there.

Point-in-time: Cboe publishes a day's statistics after the close, so each value is stamped 23:00 UTC (6 pm ET in
winter, 7 pm in summer) of its trading day; `period` is the trading day.
"""
from __future__ import annotations

import io
import urllib.error
import urllib.request
from datetime import date, datetime, timedelta, timezone

import pandas as pd

from hub_services.source_manager.broker.base import KeySpec, SourceConnector, point_in_time
from hub_services.source_manager.broker.http_util import Throttle

DAILY = 'https://cdn.cboe.com/data/us/options/market_statistics/daily/{d}_daily_options'
HISTORY = 'https://cdn.cboe.com/resources/options/volume_and_call_put_ratios/{ratio}pc.csv'
NAMES = {'total': 'TOTAL PUT/CALL RATIO', 'index': 'INDEX PUT/CALL RATIO', 'equity': 'EQUITY PUT/CALL RATIO',
         'etp': 'EXCHANGE TRADED PRODUCTS PUT/CALL RATIO', 'vix': 'CBOE VOLATILITY INDEX (VIX) PUT/CALL RATIO'}
DAILY_FROM = date(2019, 10, 7)          # the first trading day after the history file ends
PUBLISHED = pd.Timedelta(hours=23)
UA = {'User-Agent': 'Mozilla/5.0 (Arcium Data Hub)'}
_THROTTLE = Throttle(0.25)


def _get(url: str) -> bytes | None:
    """The body, or None for a day Cboe has no statistics for (403/404: weekends, holidays, not yet published)."""
    _THROTTLE.wait()
    try:
        with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=30) as r:
            return r.read()
    except urllib.error.HTTPError as exc:
        if exc.code in (403, 404):
            return None
        raise RuntimeError(f'HTTP {exc.code} from {url}') from None


def _history(ratio: str) -> pd.Series:
    """The ratio from its history file, by trading day."""
    raw = _get(HISTORY.format(ratio=ratio))
    if not raw:
        return pd.Series(dtype='float64')
    lines = raw.decode('utf-8', 'replace').splitlines()
    head = next(i for i, l in enumerate(lines) if l.upper().startswith('DATE,'))
    df = pd.read_csv(io.StringIO('\n'.join(lines[head:])), skipinitialspace=True)
    df.columns = [c.strip().upper() for c in df.columns]
    days = pd.to_datetime(df['DATE'].astype(str).str.strip(), format='mixed', errors='coerce')
    col = next(c for c in df.columns if 'P/C' in c or 'PUT/CALL' in c)      # 'P/C RATIO', 'VIX PUT/CALL RATIO'
    vals = pd.to_numeric(df[col], errors='coerce')
    s = pd.Series(vals.to_numpy(), index=days).dropna()
    return s[~s.index.isna()]


def _daily(ratio: str, start: date, end: date) -> pd.Series:
    out = {}
    d = start
    while d <= end:
        if d.weekday() < 5:
            raw = _get(DAILY.format(d=d.isoformat()))
            if raw:
                import json
                doc = json.loads(raw)
                v = next((r.get('value') for r in doc.get('ratios', []) if str(r.get('name', '')).upper() == NAMES[ratio]), None)
                try:
                    out[pd.Timestamp(d)] = float(v)
                except (TypeError, ValueError):
                    pass
        d += timedelta(days=1)
    return pd.Series(out, dtype='float64')


class CboeConnector(SourceConnector):
    connector_type = 'cboe'

    def keys(self) -> dict[str, KeySpec]:
        return {'putcall': KeySpec(
            output_kind='frame', params={'ratio': str}, incremental=True, default_interval=6 * 3600,
            description='Cboe daily put/call ratio (total, equity, index, etp or vix), stamped after the close.',
            path='sentiment/putcall/{ratio}')}

    @classmethod
    def growth_per_year(cls, key: str, params: dict) -> float | None:
        return 252.0

    def fetch(self, key: str, params: dict, since: datetime | None):
        if key != 'putcall':
            raise KeyError(f'cboe has no key {key!r}')
        ratio = str(params['ratio']).lower()
        if ratio not in NAMES:
            raise KeyError(f'ratio must be one of {sorted(NAMES)}')
        today = datetime.now(timezone.utc).date()
        if since is None:
            hist = _history(ratio)
            start = DAILY_FROM
        else:
            hist = pd.Series(dtype='float64')
            start = (since - PUBLISHED).date() - timedelta(days=3)       # re-read the last few days
        s = pd.concat([hist, _daily(ratio, start, today)]).sort_index()
        s = s[~s.index.duplicated(keep='last')]
        if s.empty:
            return pd.DataFrame(columns=['value', 'period'], index=pd.DatetimeIndex([], tz='UTC', name='available'), dtype='float64')
        days = pd.Series(pd.to_datetime(s.index, utc=True))
        return point_in_time(days + PUBLISHED, days, pd.DataFrame({'value': s.to_numpy()}))


def register(registry) -> None:
    registry.register('cboe', CboeConnector)
