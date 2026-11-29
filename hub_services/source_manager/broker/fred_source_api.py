"""FRED (St. Louis Fed) economic series. Free API key: https://fred.stlouisfed.org/docs/api/api_key.html

credentials: {"api_key": "..."}
key: series {series_id} -> DataFrame [value, period], indexed by when each value was first published

Point-in-time: FRED is asked for *initial releases only* (ALFRED, output_type=4),
so each observation carries its first-published value and the date it was
published (realtime_start). Rows are stamped at the start of the next UTC day
after publication — a backtest never sees a number before it was public, and
never sees later revisions. `period` is the date the value describes (epoch s).
Observations from before FRED archived vintages share the first vintage date.

FRED refuses first-release requests with more than 2000 vintage dates (long daily market series:
yields, spreads, VIX, oil). Those are never revised, so they're fetched as plain observations and
stamped at the start of the day after the date they describe: still never seen before public.
"""
from __future__ import annotations

from datetime import datetime

import pandas as pd

from hub_services.source_manager.broker.base import KeySpec, SourceConnector, point_in_time
from hub_services.source_manager.broker.http_util import Throttle, get_json

URL = 'https://api.stlouisfed.org/fred/series/observations'
# Days from a period's date to its typical first publication, by FRED frequency (used only when the
# first-release history can't be fetched): weekly NFCI comes out the following Wednesday, etc.
PUBLICATION_LAG_DAYS = {'D': 1, 'W': 6, 'BW': 6, 'M': 35, 'Q': 95, 'SA': 190, 'A': 370}
SERIES_URL = 'https://api.stlouisfed.org/fred/series'
_THROTTLE = Throttle(0.6)          # FRED allows 120 requests/minute
RELEASE_DAYS = 14                  # readings published this recently are written to the articles store


def release_article(sid: str, info: dict, obs: dict, published) -> dict:
    """One macro reading as an article (kind 'macro_release') (pure, tested)."""
    name = info.get('title') or sid
    units = info.get('units_short') or ''
    value = float(obs['value'])
    shown = f'{value:,.4g}' if abs(value) < 1e6 else f'{value:,.0f}'
    return {'key': f"fred:{sid}:{obs['date']}", 'published_at': published, 'source': 'fred', 'kind': 'macro_release',
            'title': f"{name}: {shown}{' ' + units if units else ''} for {obs['date']}",
            'url': f'https://fred.stlouisfed.org/series/{sid}', 'symbols': [sid], 'events': ['macro_release'],
            'data': {'series_id': sid, 'value': value, 'period': obs['date'], 'units': units,
                     'frequency': info.get('frequency_short')}}


class FredConnector(SourceConnector):
    connector_type = 'fred'

    def __init__(self, credentials: dict) -> None:
        super().__init__(credentials)
        if not self.credentials.get('api_key'):
            raise ValueError('fred credentials need api_key (free at fred.stlouisfed.org)')
        self._info: dict[str, dict] = {}
        self.article_sink = None      # new readings go to the articles store; tests swap in a list's extend

    def keys(self) -> dict[str, KeySpec]:
        return {'series': KeySpec(
            output_kind='frame', params={'series_id': str}, incremental=False, default_interval=6 * 3600,
            description='One FRED series, first-release values indexed by publication time.',
            path='macro/fred/{series_id}'),
            'latest': KeySpec(
            output_kind='frame', params={'series_id': str}, incremental=False, default_interval=6 * 3600, revisable=True,
            description="One FRED series as FRED publishes it now (revised values), by observation date, the way the "
                        "Discord hub and FRED's own charts read it. Revisions overwrite the stored values.",
            path='macro/fred_latest/{series_id}'),
            'revisions': KeySpec(
            output_kind='frame', params={'series_id': str}, incremental=False, default_interval=6 * 3600,
            description='Every published value of a FRED series (ALFRED vintages): the first release and each revision '
                        'of each period, stamped when it was published; nothing is overwritten.',
            path='macro/fred_revisions/{series_id}')}

    def fetch(self, key: str, params: dict, since: datetime | None):
        if key == 'latest':
            obs = self._observations(params['series_id'], vintages=False)
            idx = pd.DatetimeIndex(pd.to_datetime([o['date'] for o in obs], utc=True), name='date')
            return pd.DataFrame({'value': [float(o['value']) for o in obs]}, index=idx)
        if key not in ('series', 'revisions'):
            raise KeyError(f'fred has no key {key!r}')
        sid = params['series_id']
        try:
            # 'series': first releases only (ALFRED output type 4); 'revisions': every value each period has had,
            # one row per real-time period in which it held (output type 1), so each revision is its own row
            obs = self._observations(sid, vintages=True, output_type=1 if key == 'revisions' else 4)
            published = pd.to_datetime([o['realtime_start'] for o in obs], utc=True) + pd.Timedelta(days=1)
        except (RuntimeError, TimeoutError) as exc:
            timed_out = isinstance(exc, TimeoutError) or 'timed out' in str(exc).lower()
            if 'vintage dates' not in str(exc) and not timed_out:
                raise
            # A long daily series (never revised), or one FRED can't serve as first releases in time
            # (NFCI is revised back to 1971 every week): plain observations, each stamped a typical
            # publication lag after its period so nothing is visible before it was published.
            obs = self._observations(sid, vintages=False)
            lag = PUBLICATION_LAG_DAYS.get(self._frequency(sid), 1) if timed_out else 1
            published = pd.to_datetime([o['date'] for o in obs], utc=True) + pd.Timedelta(days=lag)
        frame = pd.DataFrame({'value': [float(o['value']) for o in obs]})
        if key == 'series':
            self._releases(sid, obs, published)
        return point_in_time(pd.Series(published), pd.Series([o['date'] for o in obs]), frame)

    def _releases(self, sid: str, obs: list[dict], published) -> None:
        """Each reading published in the last RELEASE_DAYS becomes a macro release in the articles
        store (stored once; the store ignores repeats)."""
        cutoff = pd.Timestamp.now(tz='UTC') - pd.Timedelta(days=RELEASE_DAYS)
        recent = [(o, t) for o, t in zip(obs, published) if t >= cutoff]
        if not recent:
            return
        try:
            info = self._series_info(sid)
            rows = [release_article(sid, info, o, t.to_pydatetime()) for o, t in recent]
            sink = self.article_sink
            if sink is None:
                from hub_services.source_manager import articles
                sink = articles.add
            sink(rows)
        except Exception as exc:              # the series still records when the store can't
            print(f'fred: {sid} releases not stored: {type(exc).__name__}: {exc}')

    def _frequency(self, sid: str) -> str:
        try:
            return str(self._series_info(sid).get('frequency_short') or '').upper()
        except Exception:
            return ''

    def _series_info(self, sid: str) -> dict:
        if sid not in self._info:
            q = {'series_id': sid, 'api_key': self.credentials['api_key'], 'file_type': 'json'}
            got = get_json(SERIES_URL, q, timeout=60, throttle=_THROTTLE).get('seriess') or [{}]
            self._info[sid] = got[0]
        return self._info[sid]

    def _observations(self, series_id: str, vintages: bool, output_type: int = 4) -> list[dict]:
        q = {'series_id': series_id, 'api_key': self.credentials['api_key'], 'file_type': 'json'}
        if vintages:   # ALFRED: 4 = initial releases only, 1 = every value by real-time period (all revisions)
            q.update(output_type=output_type, realtime_start='1776-07-04', realtime_end='9999-12-31')
        for attempt in (1, 2):   # one retry: FRED is sometimes slow on long series (NFCI timed out)
            try:
                data = get_json(URL, q, timeout=60, throttle=_THROTTLE)
                break
            except RuntimeError as exc:
                if attempt == 2 or 'timed out' not in str(exc).lower():
                    raise
            except TimeoutError:
                if attempt == 2:
                    raise
        obs = [o for o in data.get('observations', []) if o.get('value') not in (None, '', '.')]
        if not obs:
            raise RuntimeError(f'FRED returned no observations for {series_id}')
        return obs


def register(registry) -> None:
    registry.register('fred', FredConnector)
