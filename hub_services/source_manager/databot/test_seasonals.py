"""Seasonals.    python -m pytest hub_services/source_manager/databot/test_seasonals.py -q"""
import numpy as np
import pandas as pd

from hub_services.source_manager.databot import seasonals as SZ


def closes(years=4):
    """Weekday closes that rise 1% over each January and are flat the rest of the year."""
    idx = pd.bdate_range('2020-01-01', periods=years * 261, tz='UTC') + pd.Timedelta(hours=21)
    level, out = 100.0, []
    for t in idx:
        if t.month == 1:
            level *= 1.01 ** (1 / 21)
        out.append(level)
    return pd.Series(out, index=idx)


def test_month_stats_point_in_time():
    f = SZ.compute(closes())
    assert set(f) == {'returns', 'month', 'quarter', 'weekday', 'summary'}
    m = f['month']
    assert m.index.is_unique and len(m) >= 20
    last = m.iloc[-1]
    assert last['m01_up'] == 1.0 and last['m01_mean'] > 0.005       # January always up
    assert last['m06_up'] == 0.0 and abs(last['m06_mean']) < 1e-9    # June flat
    s = f['summary'].iloc[-1]
    assert s['best_month'] == 1.0 and 0 <= s['up_years'] <= 1
    # point-in-time: an earlier snapshot only knows the years before it
    assert m.iloc[0]['m01_n'] < last['m01_n']


def test_efficiency_and_short_history():
    assert SZ.efficiency(pd.Series([1.0, 2.0, 3.0])) == 1.0
    assert round(SZ.efficiency(pd.Series([1.0, 2.0, 1.0, 2.0])), 3) == round(1 / 3, 3)
    assert SZ.compute(closes(1)) == {}
    assert np.isnan(SZ.efficiency(pd.Series([1.0])))
