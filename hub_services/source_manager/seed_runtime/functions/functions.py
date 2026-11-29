"""Hub seed runtime: the subset of the engine's functions.functions that
seed source APIs import (derived_rates, resample_ohlcv), without the
engine-only imports (db_paths, statsmodels, powerlaw)."""
import pandas as pd
import numpy as np

# ── OANDA granularity helpers ─────────────────────────────────────────────

_OANDA_RATE_ORDER = [
    'S5', 'S10', 'S15', 'S30',
    'M1', 'M2', 'M4', 'M5', 'M10', 'M15', 'M30',
    'H1', 'H2', 'H3', 'H4', 'H6', 'H8', 'H12',
    'D', 'W', 'M',
]

_RATE_TO_OFFSET = {
    'S5':  '5s',    'S10': '10s',   'S15': '15s',  'S30': '30s',
    'M1':  '1min',  'M2':  '2min',  'M4':  '4min', 'M5':  '5min',
    'M10': '10min', 'M15': '15min', 'M30': '30min',
    'H1':  '1h',    'H2':  '2h',    'H3':  '3h',   'H4':  '4h',
    'H6':  '6h',    'H8':  '8h',    'H12': '12h',
    'D':   '1D',    'W':   '1W',    'M':   'ME',
}


def derived_rates(base_rate: str) -> list:
    """Return all standard OANDA granularities coarser than base_rate, in ascending period order."""
    rate = str(base_rate).upper()
    if rate not in _OANDA_RATE_ORDER:
        return []
    return _OANDA_RATE_ORDER[_OANDA_RATE_ORDER.index(rate) + 1:]


def resample_ohlcv(df: pd.DataFrame, target_rate: str) -> pd.DataFrame:
    """
    Resample an OHLCV DataFrame to a lower-frequency (longer-period) granularity.

    df must have columns: time, open, high, low, close, volume
    where time is UTC ISO 8601 strings or any datetime-like values.
    target_rate is an OANDA-style granularity string, e.g. 'M5', 'H1', 'D'.

    Returns as many complete bars as the source data allows — never fewer than
    the data permits even when fewer samples exist than requested.
    Returns an empty DataFrame if df is empty or target_rate is unrecognised.
    """
    _empty = pd.DataFrame(columns=['time', 'open', 'high', 'low', 'close', 'volume'])
    if df is None or df.empty:
        return _empty
    offset = _RATE_TO_OFFSET.get(str(target_rate).upper())
    if offset is None:
        return _empty
    try:
        times = pd.to_datetime(df['time'], errors='coerce')
        # Strip tzinfo so the resampled index is always tz-naive (matches input)
        if times.dt.tz is not None:
            times = times.dt.tz_localize(None)
        times.name = 'time'
        ohlcv = df[['open', 'high', 'low', 'close', 'volume']].copy()
        ohlcv.index = times
        resampled = ohlcv.resample(offset, closed='left', label='left').agg({
            'open':   'first',
            'high':   'max',
            'low':    'min',
            'close':  'last',
            'volume': 'sum',
        }).dropna(how='any')
        if resampled.empty:
            return _empty
        resampled = resampled.reset_index()
        # ensure tz-naive 'time' in output regardless of resample behaviour
        if resampled['time'].dt.tz is not None:
            resampled['time'] = resampled['time'].dt.tz_localize(None)
        resampled.index = range(len(resampled))
        return resampled[['time', 'open', 'high', 'low', 'close', 'volume']]
    except Exception:
        return _empty
