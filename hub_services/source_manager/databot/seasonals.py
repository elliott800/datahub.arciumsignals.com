"""Seasonals (pure, tested): an instrument's seasonal statistics, recomputed at each month end from the daily closes
public then, so the history of what the seasonals said is kept point-in-time (Fusion "Cycle probability": the
probability of an up month and an up quarter, with descriptive statistics).

compute(closes) -> frames, each with one row per month end (stamped at that month's last close):

  returns   the month's return, the quarter's return when the month ends a quarter, the year-to-date return
  month     for each calendar month m01 .. m12, over every earlier year: n (years), up (share of up months),
            mean, median, std, min, max (monthly returns, fractions)
  quarter   the same for q1 .. q4 (quarterly returns)
  weekday   the same for mon .. fri (daily returns)
  summary   the whole history of monthly returns: n, up, mean, median, std, skew, kurt (excess), min, max;
            best / worst calendar month (1-12, by mean), the share of positive years, and the 12-month fractal
            efficiency (net move / path length of the last 12 monthly closes; 1 = a straight line)

A month end needs at least two years of monthly returns before it is computed.
"""
from __future__ import annotations

import numpy as np
import pandas as pd

MIN_MONTHS = 24
STATS = ('n', 'up', 'mean', 'median', 'std', 'min', 'max')
WEEKDAYS = ('mon', 'tue', 'wed', 'thu', 'fri')


def _stats(r: pd.Series) -> dict:
    r = r.dropna()
    if r.empty:
        return {k: np.nan for k in STATS}
    return {'n': float(len(r)), 'up': float((r > 0).mean()), 'mean': float(r.mean()), 'median': float(r.median()),
            'std': float(r.std()) if len(r) > 1 else np.nan, 'min': float(r.min()), 'max': float(r.max())}


def efficiency(closes: pd.Series) -> float:
    """Fractal efficiency of a path: |net move| / sum of |steps| (1 = straight, near 0 = noise)."""
    c = closes.dropna().to_numpy()
    if len(c) < 3:
        return np.nan
    path = np.abs(np.diff(c)).sum()
    return float(abs(c[-1] - c[0]) / path) if path > 0 else np.nan


def compute(closes: pd.Series) -> dict[str, pd.DataFrame]:
    s = pd.Series(closes, dtype='float64').dropna().sort_index()
    s = s[~s.index.duplicated(keep='last')]
    if len(s) < 60:
        return {}
    ends = s.groupby([s.index.year, s.index.month]).tail(1)            # each month's last close (and its stamp)
    mret = ends.pct_change()
    months = pd.Series(ends.index.month, index=ends.index)
    quarters = pd.Series(ends.index.quarter, index=ends.index)
    qends = ends[ends.index.month.isin([3, 6, 9, 12])]
    qret = qends.pct_change()
    dret = s.pct_change()
    yends = ends[ends.index.month == 12]
    rows = {'returns': [], 'month': [], 'quarter': [], 'weekday': [], 'summary': []}
    stamps = []
    for i, t in enumerate(ends.index):
        hist = mret.iloc[:i + 1].dropna()
        if len(hist) < MIN_MONTHS:
            continue
        stamps.append(t)
        prev_dec = yends[yends.index < t]
        ytd = float(ends.iloc[i] / prev_dec.iloc[-1] - 1) if len(prev_dec) else np.nan
        rows['returns'].append({'month': mret.iloc[i], 'quarter': qret.get(t, np.nan) if t in qret.index else np.nan,
                                'ytd': ytd})
        mh = months.loc[hist.index]
        row = {}
        for m in range(1, 13):
            for k, v in _stats(hist[mh == m]).items():
                row[f'm{m:02d}_{k}'] = v
        rows['month'].append(row)
        qh = qret[qret.index <= t].dropna()
        qq = quarters.loc[qh.index] if len(qh) else pd.Series(dtype='int64')
        row = {}
        for q in range(1, 5):
            for k, v in _stats(qh[qq == q] if len(qh) else qh).items():
                row[f'q{q}_{k}'] = v
        rows['quarter'].append(row)
        dh = dret[dret.index <= t].dropna()
        row = {}
        for d, name in enumerate(WEEKDAYS):
            for k, v in _stats(dh[dh.index.weekday == d]).items():
                row[f'{name}_{k}'] = v
        rows['weekday'].append(row)
        means = hist.groupby(mh.to_numpy()).mean()
        yr = ends[ends.index <= t]
        yrs = yr[yr.index.month == 12].pct_change().dropna()
        rows['summary'].append({**{k: v for k, v in _stats(hist).items()},
                                'skew': float(hist.skew()), 'kurt': float(hist.kurt()),
                                'best_month': float(means.idxmax()), 'worst_month': float(means.idxmin()),
                                'up_years': float((yrs > 0).mean()) if len(yrs) else np.nan,
                                'efficiency_12m': efficiency(ends.iloc[max(0, i - 12):i + 1])})
    if not stamps:
        return {}
    idx = pd.DatetimeIndex(stamps, name='available')
    return {k: pd.DataFrame(v, index=idx).astype('float64') for k, v in rows.items()}
