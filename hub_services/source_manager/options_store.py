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


# ── wh_options_daily: one daily option history per contract (owner, Dec 31 2026) ────────────────────────
# Massive Flat Files day bars (wh_massive_options_eod) up to the last day Massive loaded, then Yahoo's closing
# snapshots (wh_options, the last snapshot of each New York day) after it. Only the Options tracker's names: the
# Dow 30, the Nasdaq 100 and the ETFs (lists 'Options: ...', their symbols and the fund lists they point to).
# source says which feed a row came from. Massive rows have open/high/low/close/trades, spot is the underlying's
# close (wh_massive_eod_stock); Yahoo rows have close = last trade, bid/ask, open interest, iv and greeks.
DAILY_VIEW = """
CREATE TABLE IF NOT EXISTS wh_massive_options_eod (
  underlying text NOT NULL, expiry date NOT NULL, side "char" NOT NULL, strike real NOT NULL, day date NOT NULL,
  open real, high real, low real, close real, volume real, trades integer,
  PRIMARY KEY (underlying, day, expiry, side, strike));
CREATE TABLE IF NOT EXISTS wh_massive_options_days (
  day date PRIMARY KEY, rows integer NOT NULL, underlyings integer NOT NULL, loaded_at timestamptz NOT NULL DEFAULT now());
CREATE TABLE IF NOT EXISTS wh_massive_eod_stock (
  ticker text NOT NULL, day date NOT NULL, high double precision, low double precision, close double precision,
  PRIMARY KEY (ticker, day));
DROP VIEW IF EXISTS wh_options_daily;
CREATE VIEW wh_options_daily AS
WITH opt AS (SELECT member, member_type FROM wh_list_members WHERE list_name LIKE 'Options: %'),
uni AS (
  (SELECT upper(member) AS s FROM opt WHERE member_type = 'symbol'
   UNION
   SELECT upper(h.member) FROM opt JOIN wh_list_members h ON h.list_name = opt.member AND h.member_type = 'symbol'
   WHERE opt.member_type = 'list')
  EXCEPT SELECT upper(member) FROM opt WHERE member_type = 'exclude'),
cut AS (SELECT coalesce(max(day), DATE '1900-01-01') AS d FROM wh_massive_options_days WHERE rows > 0),
y AS (
  SELECT DISTINCT ON (upper(k.params->>'ticker'), (o.ts AT TIME ZONE 'America/New_York')::date, o.expiry, o.side, o.strike)
         upper(k.params->>'ticker') AS underlying, (o.ts AT TIME ZONE 'America/New_York')::date AS day,
         o.expiry, o.side, o.strike, o.last, o.bid, o.ask, o.volume, o.open_interest, o.iv, o.spot,
         o.delta, o.gamma, o.vega, o.theta
  FROM wh_options o JOIN wh_series s ON s.series_id = o.series_id JOIN wh_hooks k ON k.hook_id = s.hook_id
  WHERE k.connection_name = 'yahoo' AND k.key = 'options.chain'
  ORDER BY 1, 2, 3, 4, 5, o.ts DESC)
SELECT 'massive'::text AS source, e.underlying, e.day, e.expiry, e.side::text AS side, e.strike::float8 AS strike,
       e.open::float8 AS open, e.high::float8 AS high, e.low::float8 AS low, e.close::float8 AS close,
       e.volume::float8 AS volume, e.trades, NULL::float8 AS bid, NULL::float8 AS ask, NULL::float8 AS open_interest,
       NULL::float8 AS iv, st.close::float8 AS spot, NULL::float8 AS delta, NULL::float8 AS gamma,
       NULL::float8 AS vega, NULL::float8 AS theta
FROM wh_massive_options_eod e CROSS JOIN cut
LEFT JOIN wh_massive_eod_stock st ON st.ticker = e.underlying AND st.day = e.day
WHERE e.day <= cut.d AND e.underlying IN (SELECT s FROM uni)
UNION ALL
SELECT 'yahoo', y.underlying, y.day, y.expiry, y.side::text, y.strike::float8, NULL, NULL, NULL, y.last::float8,
       y.volume::float8, NULL, y.bid::float8, y.ask::float8, y.open_interest::float8, y.iv::float8, y.spot::float8,
       y.delta::float8, y.gamma::float8, y.vega::float8, y.theta::float8
FROM y CROSS JOIN cut
WHERE y.day > cut.d AND y.underlying IN (SELECT s FROM uni);
"""


def ensure_daily_view() -> None:
    """(Re)create wh_options_daily; needs the lists tables (lists.ensure_schema)."""
    with pg.conn() as c:
        c.execute("SELECT pg_advisory_xact_lock(hashtext('hub_services:options_daily'))")
        c.execute(DAILY_VIEW)
