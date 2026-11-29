"""Filing ticks: one row per 8-K, Form 4 and 13D at its acceptance time.

    python -m pytest hub_services/source_manager/databot/test_filing_ticks.py -q
"""
import pandas as pd

from hub_services.source_manager.databot import filing_ticks as ft

T = lambda s: pd.Timestamp(s, tz='UTC')  # noqa: E731


def test_each_form_becomes_its_own_tick_series():
    recs = [
        {'time': T('2026-10-30 20:30'), 'data': {'form': '8-K', 'items': '2.02,9.01', 'events': 'earnings'}},
        {'time': T('2026-11-03 22:01'), 'data': {'form': '4', 'role': 'officer (CFO)', 'buy_shares': 0, 'buy_value': 0,
                                                 'sell_shares': 1000, 'sell_value': 250000.5}},
        {'time': T('2026-11-03 22:01'), 'data': {'form': '4', 'role': 'director', 'buy_shares': 50, 'buy_value': 12000,
                                                 'sell_shares': 0, 'sell_value': 0}},
        {'time': T('2026-11-05 12:00'), 'data': {'form': 'SC 13D/A'}},
        {'time': T('2026-11-06 12:00'), 'data': {'form': '10-Q'}},                     # not one of these forms
    ]
    out = ft.ticks(recs)
    assert set(out) == {'8-K', '4', '13D'}
    k8 = out['8-K'].iloc[0]
    assert k8['item_2_02'] == 1 and k8['item_9_01'] == 1 and k8['item_5_02'] == 0 and k8['event_earnings'] == 1
    f4 = out['4']
    assert len(f4) == 2 and f4.index.is_unique                                     # same instant, a microsecond apart
    assert f4.iloc[0]['net_shares'] == -1000 and f4.iloc[0]['officer'] == 1
    assert f4.iloc[1]['net_value'] == 12000 and f4.iloc[1]['director'] == 1
    assert out['13D'].iloc[0]['amendment'] == 1
    assert all(df.dtypes.eq('float64').all() for df in out.values())


def test_no_matching_filings_gives_nothing():
    assert ft.ticks([{'time': T('2026-01-01'), 'data': {'form': '10-K'}}]) == {}
