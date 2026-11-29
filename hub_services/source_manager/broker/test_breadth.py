"""Breadth from weekly closes: new highs / lows and the share above the average (pure).

    python -m pytest hub_services/source_manager/broker/test_breadth.py -q
"""
import numpy as np
import pandas as pd

from hub_services.source_manager.broker.yahoo_source_api import above_ma, highs_lows


def closes(n_weeks=60, n_members=60):
    idx = pd.date_range('2025-01-06', periods=n_weeks, freq='W-MON')
    up = np.arange(1, n_weeks + 1, dtype=float)
    px = pd.DataFrame({f'U{i}': up for i in range(n_members // 2)} | {f'D{i}': up[::-1] for i in range(n_members // 2)},
                      index=idx)
    return px


def test_highs_and_lows_count_members_at_their_extremes():
    f = highs_lows(closes(), 52)
    last = f.iloc[-1]
    assert last['highs'] == 30 and last['lows'] == 30 and last['value'] == 0 and last['members'] == 60
    assert len(f) == 60 - 51                         # weeks with 52 weeks of history
    assert f.index[0] == pd.Timestamp('2026-01-02 21:00', tz='UTC')   # the Friday close of that week


def test_above_ma_still_works():
    f = above_ma(closes(), 10)
    assert (f['value'] == 50).all()
