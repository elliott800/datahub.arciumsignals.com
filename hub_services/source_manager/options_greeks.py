"""Greeks for recorded option chains: delta, gamma, vega and theta from each contract's implied volatility.

Black-Scholes-Merton with a continuous dividend yield:
    d1 = (ln(S/K) + (r - q + sigma^2 / 2) T) / (sigma sqrt T),   d2 = d1 - sigma sqrt T
    delta  call e^-qT N(d1)          put e^-qT (N(d1) - 1)
    gamma  e^-qT n(d1) / (S sigma sqrt T)                         (per $1 of the underlying)
    vega   S e^-qT n(d1) sqrt T / 100                             (per 1 point of volatility)
    theta  call -S e^-qT n(d1) sigma / (2 sqrt T) - r K e^-rT N(d2) + q S e^-qT N(d1)
           put  -S e^-qT n(d1) sigma / (2 sqrt T) + r K e^-rT N(-d2) - q S e^-qT N(-d1),   / 365   (per calendar day)
Inputs, all as known at the snapshot:
    S      the underlying's price recorded with the snapshot
    T      years (365 days) from the snapshot to 16:00 New York on the expiry date
    sigma  the contract's implied volatility (as the source gives it); none below MIN_IV (stale quotes) get greeks
    r      the Treasury yield for T, interpolated linearly on the FRED constant-maturity curve (1 and 3 months, 6
           months, 1, 2, 10, 20 and 30 years, whichever are recorded), flat beyond its ends
    q      the stock's dividend yield from the Data Hub's stats (datahub.stats.<ticker>, daily dividend_yield); 0 for a
           fund or a stock without one
US equity options can be exercised early; BSM treats them as European, so deep in-the-money contracts near a
dividend are slightly off. Model values, not quotes.
"""
from __future__ import annotations

import math
from bisect import bisect_left
from datetime import date, datetime, time, timezone
from zoneinfo import ZoneInfo

NY = ZoneInfo('America/New_York')
MIN_IV = 0.01
TINY = 1e-30            # smaller than this is stored as 0 (real columns underflow below ~1e-38)
YEAR_DAYS = 365.0
TENORS = {'DGS1MO': 1 / 12, 'DGS3MO': 0.25, 'DGS6MO': 0.5, 'DGS1': 1.0, 'DGS2': 2.0, 'DGS10': 10.0, 'DGS20': 20.0,
          'DGS30': 30.0}

_SQRT2PI = math.sqrt(2 * math.pi)


def _n(x: float) -> float:
    return math.exp(-0.5 * x * x) / _SQRT2PI


def _N(x: float) -> float:
    return 0.5 * math.erfc(-x / math.sqrt(2))


def bsm(S: float, K: float, T: float, r: float, q: float, sigma: float, call: bool) -> tuple | None:
    """(delta, gamma, vega, theta) or None when an input cannot price the contract (pure, tested)."""
    if not all(isinstance(v, (int, float)) and math.isfinite(v) for v in (S, K, T, r, q, sigma)):
        return None
    if S <= 0 or K <= 0 or T <= 0 or sigma < MIN_IV:
        return None
    st = sigma * math.sqrt(T)
    d1 = (math.log(S / K) + (r - q + 0.5 * sigma * sigma) * T) / st
    d2 = d1 - st
    dq, dr = math.exp(-q * T), math.exp(-r * T)
    pdf = _n(d1)
    gamma = dq * pdf / (S * st)
    vega = S * dq * pdf * math.sqrt(T) / 100
    decay = -S * dq * pdf * sigma / (2 * math.sqrt(T))
    if call:
        delta = dq * _N(d1)
        theta = decay - r * K * dr * _N(d2) + q * S * dq * _N(d1)
    else:
        delta = dq * (_N(d1) - 1)
        theta = decay + r * K * dr * _N(-d2) - q * S * dq * _N(-d1)
    return tuple(0.0 if abs(x) < TINY else x for x in (delta, gamma, vega, theta / YEAR_DAYS))


def years_to_expiry(ts: datetime, expiry: date) -> float:
    end = datetime.combine(expiry, time(16, 0), tzinfo=NY).astimezone(timezone.utc)
    return (end - ts.astimezone(timezone.utc)).total_seconds() / (YEAR_DAYS * 86400)


def rate_for(curve: list[tuple[float, float]], T: float) -> float:
    """Linear interpolation on [(tenor years, rate as a fraction)] sorted by tenor; flat beyond the ends (pure)."""
    if not curve:
        return 0.0
    xs = [x for x, _ in curve]
    i = bisect_left(xs, T)
    if i == 0:
        return curve[0][1]
    if i >= len(curve):
        return curve[-1][1]
    (x0, y0), (x1, y1) = curve[i - 1], curve[i]
    return y0 + (y1 - y0) * (T - x0) / (x1 - x0)


# ── reading the curve and dividend yields from the warehouse ────────────────────────────────────────────────────────

def curve_at(c, ts: datetime) -> list[tuple[float, float]]:
    """The Treasury curve as of ts: each recorded tenor's latest value at or before ts, as fractions."""
    out = []
    for sid, tenor in TENORS.items():
        row = c.execute("""SELECT v.value FROM wh_series s JOIN wh_values v USING (series_id)
                           WHERE s.hook_id = %s AND s.field = 'value' AND v.ts <= %s ORDER BY v.ts DESC LIMIT 1""",
                        (f'fred.series.{sid}', ts)).fetchone()
        if row and row['value'] is not None:
            out.append((tenor, float(row['value']) / 100))
    return sorted(out)


def dividend_yield_at(c, ticker: str | None, ts: datetime) -> float:
    if not ticker:
        return 0.0
    row = c.execute("""SELECT v.value FROM wh_series s JOIN wh_values v USING (series_id)
                       WHERE s.hook_id = %s AND s.part = 'daily' AND s.field = 'dividend_yield' AND v.ts <= %s
                       ORDER BY v.ts DESC LIMIT 1""", (f'datahub.stats.{ticker.upper()}', ts)).fetchone()
    v = float(row['value']) if row and row['value'] is not None else 0.0
    return v if math.isfinite(v) and 0 <= v < 0.5 else 0.0


def greeks_for(rows: list[tuple], curve: list[tuple[float, float]], q: float) -> list[tuple]:
    """Snapshot rows (ts, expiry, side, strike, last, bid, ask, volume, oi, iv, spot) -> the same rows with
    (delta, gamma, vega, theta) appended (None where they cannot be computed) (pure, tested)."""
    out = []
    for r in rows:
        ts, expiry, side, strike, iv, spot = r[0], r[1], r[2], r[3], r[9], r[10]
        T = years_to_expiry(ts, expiry)
        g = bsm(spot, strike, T, rate_for(curve, T), q, iv, side == 'C') if iv is not None and spot is not None else None
        out.append((*r, *(g if g else (None, None, None, None))))
    return out
