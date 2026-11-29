"""CFTC Commitments of Traders — weekly futures positioning (Legacy, futures only).
No key. https://publicreporting.cftc.gov (Socrata dataset 6dca-aqww)

credentials: {} (use "none")      key: positions {market_code}  -> DataFrame [positions..., period]

Point-in-time: positions are as of Tuesday but published Friday 15:30 ET, so rows
are stamped Friday 21:30 UTC (report date + 3 days); `period` is the as-of date.
Holiday weeks publish a business day or two later than that stamp.

Useful market codes: 099741 EUR, 097741 JPY, 096742 GBP, 090741 CAD, 092741 CHF,
232741 AUD, 112741 NZD, 095741 MXN, 098662 USD index, 088691 gold, 067651 WTI,
13874A S&P 500 e-mini.
"""
from __future__ import annotations

from datetime import datetime

import pandas as pd

from hub_services.source_manager.broker.base import KeySpec, SourceConnector, point_in_time
from hub_services.source_manager.broker.http_util import Throttle, get_json

URL = 'https://publicreporting.cftc.gov/resource/6dca-aqww.json'
_THROTTLE = Throttle(0.5)
RELEASE_LAG = pd.Timedelta(days=3, hours=21, minutes=30)     # Tuesday as-of -> Friday 15:30 ET
FIELDS = {                                   # source column -> stored name
    'open_interest_all': 'open_interest',
    'noncomm_positions_long_all': 'noncomm_long',
    'noncomm_positions_short_all': 'noncomm_short',
    'noncomm_postions_spread_all': 'noncomm_spread',      # (sic) CFTC's spelling
    'comm_positions_long_all': 'comm_long',
    'comm_positions_short_all': 'comm_short',
    'nonrept_positions_long_all': 'nonrept_long',
    'nonrept_positions_short_all': 'nonrept_short',
}


class CftcConnector(SourceConnector):
    connector_type = 'cftc'

    def keys(self) -> dict[str, KeySpec]:
        return {'positions': KeySpec(
            output_kind='frame', params={'market_code': str}, incremental=True, default_interval=12 * 3600,
            description='Weekly COT positions (open interest, non-commercial/commercial/non-reportable long & short).',
            path='positioning/cot/{market_code}')}

    @classmethod
    def growth_per_year(cls, key: str, params: dict) -> float | None:
        return 52.18                         # one report per week, per stored column

    def fetch(self, key: str, params: dict, since: datetime | None):
        if key != 'positions':
            raise KeyError(f'cftc has no key {key!r}')
        code = params['market_code'].replace("'", '')
        where = f"cftc_contract_market_code='{code}'"
        if since is not None:
            as_of_from = since - RELEASE_LAG - pd.Timedelta(days=7)
            where += f" AND report_date_as_yyyy_mm_dd >= '{as_of_from.strftime('%Y-%m-%dT00:00:00')}'"
        rows = get_json(URL, {'$where': where, '$order': 'report_date_as_yyyy_mm_dd',
                              '$limit': 5000, '$select': ','.join(['report_date_as_yyyy_mm_dd', *FIELDS])},
                        throttle=_THROTTLE)
        if not isinstance(rows, list):
            raise RuntimeError(f'unexpected CFTC response: {str(rows)[:200]}')
        if not rows:
            return pd.DataFrame(columns=[*FIELDS.values(), 'period'],
                                index=pd.DatetimeIndex([], tz='UTC', name='available'), dtype='float64')
        as_of = pd.Series(pd.to_datetime([r['report_date_as_yyyy_mm_dd'] for r in rows], utc=True))
        frame = pd.DataFrame({name: [float(r[src]) if r.get(src) not in (None, '') else None for r in rows]
                              for src, name in FIELDS.items()})
        frame = frame[~as_of.duplicated(keep='last').to_numpy()].reset_index(drop=True)
        as_of = as_of[~as_of.duplicated(keep='last')].reset_index(drop=True)
        return point_in_time(as_of + RELEASE_LAG, as_of, frame)


def register(registry) -> None:
    registry.register('cftc', CftcConnector)
