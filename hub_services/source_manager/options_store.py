"""Compact storage for option-chain snapshots (wh_options), instead of one JSON record per strike.

An options.chain hook's output is {'spot': frame(close), '<expiry>': {'calls': frame, 'puts': frame}, ...}
with one row per strike (see broker/yahoo_source_api.py). Each snapshot becomes typed rows
    (series_id, ts, expiry, side 'C'/'P', strike, last, bid, ask, volume, open_interest, iv, spot)
in float4 columns: about a fifth of the JSON size. Each row also gets delta, gamma, vega and theta, computed from its
implied volatility as of the snapshot (options_greeks.py). One wh_series row (store 'options') per hook carries the
row count and time span for the storage planner, which trims options like any other stream.
"""
from __future__ import annotations

from datetime import date, datetime

import math

import pandas as pd

from hub_services.common import pg

_BATCH = 1000
FIELDS = {'lastPrice': 'last', 'bid': 'bid', 'ask': 'ask', 'volume': 'volume',
          'openInterest': 'open_interest', 'impliedVolatility': 'iv'}


def is_chain(out) -> bool:
    return isinstance(out, dict) and 'spot' in out and any(isinstance(v, dict) for v in out.values())


def _num(v):
    try:
        f = float(v)
    except (TypeError, ValueError):
        return None
    return None if math.isnan(f) or math.isinf(f) else f


def rows_of(out: dict) -> tuple[datetime, list[tuple]]:
    """Chain output -> (snapshot time, [(ts, expiry, side, strike, last, bid, ask, volume, oi, iv, spot)]) (pure)."""
    spot_df = out['spot']
    ts = pd.Timestamp(spot_df.index[0]).to_pydatetime()
    spot = _num(spot_df['close'].iloc[0])
    rows = []
    for exp, sides in out.items():
        if exp == 'spot' or not isinstance(sides, dict):
            continue
        expiry = date.fromisoformat(str(exp)[:10])
        for side, df in sides.items():
            code = 'C' if side.startswith('call') else 'P'
            for rec in df.to_dict('records'):
                strike = _num(rec.get('strike'))
                if strike is None:
                    continue
                rows.append((ts, expiry, code, strike, *(_num(rec.get(k)) for k in FIELDS), spot))
    return ts, rows


def write(hook_id: str, out: dict, ticker: str | None = None) -> int:
    """Store one snapshot with its greeks; a snapshot already stored (same time) is not written twice.
    Returns rows inserted."""
    from hub_services.source_manager import options_greeks
    ts, rows = rows_of(out)
    if not rows:
        return 0
    inserted = 0
    with pg.conn() as c:
        rows = options_greeks.greeks_for(rows, options_greeks.curve_at(c, ts),
                                         options_greeks.dividend_yield_at(c, ticker, ts))
        sid = c.execute(f"""
            INSERT INTO {pg.tbl('series')} (hook_id, part, field, store) VALUES (%s, 'chain', '', 'options')
            ON CONFLICT (hook_id, part, field, store) DO UPDATE SET store = EXCLUDED.store
            RETURNING series_id
        """, (hook_id,)).fetchone()['series_id']
        for start in range(0, len(rows), _BATCH):
            chunk = rows[start:start + _BATCH]
            params = [x for r in chunk for x in (sid, *r)]
            inserted += c.execute(f"""
                INSERT INTO {pg.tbl('options')} (series_id, ts, expiry, side, strike, last, bid, ask, volume,
                                                 open_interest, iv, spot, delta, gamma, vega, theta)
                VALUES {','.join(['(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)'] * len(chunk))}
                ON CONFLICT (series_id, ts, expiry, side, strike) DO NOTHING
            """, params).rowcount
        if inserted:
            c.execute(f"""
                UPDATE {pg.tbl('series')} SET n_rows = n_rows + %s, first_ts = LEAST(first_ts, %s),
                       last_ts = GREATEST(last_ts, %s) WHERE series_id = %s
            """, (inserted, ts, ts, sid))
    return inserted
