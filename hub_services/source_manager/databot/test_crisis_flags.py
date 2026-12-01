"""Global crisis flags.    python -m pytest hub_services/source_manager/databot/test_crisis_flags.py -q"""
import json
import math
import os

import numpy as np
import pandas as pd

from hub_services.source_manager.databot import crisis_flags as CF

T0 = pd.Timestamp('2026-11-27 22:00', tz='UTC')


def daily(values, end=T0):
    idx = pd.bdate_range(end=end.normalize(), periods=len(values), tz='UTC') + pd.Timedelta(hours=21)
    return pd.Series(values, index=idx, dtype='float64')


def monthly(values, end=T0):
    idx = pd.date_range(end=end.normalize(), periods=len(values), freq='MS', tz='UTC')
    return pd.Series(values, index=idx, dtype='float64')


def test_percentile_rules_and_directions():
    ev = CF.evaluate({'spreads': {'10y-2y': 0.42, '2y-3m': 0.1}, 'unemployment': 4.2, 'cpi': 3.0, 'put_call': 1.3,
                      'gdp_growth': 2.0, 'export_move': 0.02, 'export_side': 'importer'},
                     pct={'yield_curve': 0.8, 'unemployment': 0.9, 'cpi': 0.1, 'put_call': 0.75, 'gdp_growth': 0.5,
                          'export_move': 0.9})
    s = ev['signals']
    assert s['yield_curve'] == CF.BULL                       # high curve: bullish
    assert s['unemployment'] == CF.BEAR                      # high unemployment: bearish
    assert s['cpi'] == CF.BULL                               # low inflation: bullish
    assert s['put_call'] == CF.BULL                          # above 1.20: bullish (contrarian)
    assert s['gdp_growth'] == CF.OK                          # between the 30th and 70th: neutral
    assert s['export_move'] == CF.BEAR                       # oil up for an importer: bearish
    assert math.isnan(s['index_rise'])                       # no figure: n/a, not counted
    assert ev['bull'] == 3 and ev['bear'] == 2 and ev['status'] == 0.0      # net 1/5 = 20%: within the band


def test_classic_triggers_and_thin_history():
    ev = CF.evaluate({'spreads': {'10y-3m': -0.2}, 'sahm': 0.6}, pct={'yield_curve': 0.5, 'sahm': None})
    assert ev['signals']['yield_curve'] == CF.BEAR and ev['signals']['sahm'] == CF.BEAR
    ev = CF.evaluate({'cpi': 9.0}, pct={'cpi': None})       # too little history: shown, not flagged
    assert ev['signals']['cpi'] == CF.OK


def test_put_call_and_capacity_classics():
    s = CF.evaluate({'put_call': 1.25, 'capacity': 92.0}, pct={'put_call': 0.05, 'capacity': 0.5})['signals']
    assert s['put_call'] == CF.BULL and s['capacity'] == CF.BEAR
    s = CF.evaluate({'put_call': 0.6, 'capacity': 80.0}, pct={'put_call': 0.9, 'capacity': 0.1})['signals']
    assert s['put_call'] == CF.BEAR and s['capacity'] == CF.BULL
    s = CF.evaluate({'put_call': 0.9, 'capacity': 72.0})['signals']
    assert s['put_call'] == CF.OK and s['capacity'] == CF.BEAR


def test_weights_and_crisis_news():
    ev = CF.evaluate({'gdp_growth': 3.0, 'gdp_estimate': -2.0}, pct={'gdp_growth': 0.9, 'gdp_estimate': 0.1})
    assert ev['bull'] == 2 and ev['bear'] == 2                # both count double
    ev = CF.evaluate({'gdp_growth': 3.0}, {'quake': {'text': 'x', 'signal': CF.BEAR}})
    assert ev['status'] == -2.0                               # any crisis news: Crisis warning


def test_series_helpers():
    px = daily([100] * 30 + [110, 94, 95, 99])
    assert round(CF.largest_rise(px, 21), 4) == 0.1           # 100 -> 110
    assert round(CF.largest_fall(px, 21), 4) == round(94 / 110 - 1, 4)
    assert CF.rank(pd.Series(range(100), dtype='float64'), 89.0) == 0.895
    assert CF.rank(pd.Series([1.0] * 5), 1.0) is None         # under 30 observations
    u = monthly([4.0] * 13 + [4.3, 4.6, 4.9])
    assert round(CF.sahm_from(u).iloc[-1], 2) == 0.6
    assert round(CF.annualize(pd.Series([1.0])).iloc[0], 3) == round((1.01 ** 4 - 1) * 100, 3)


def test_staleness():
    s = monthly([5.0] * 3, end=T0 - pd.Timedelta(days=500))
    assert CF.current(s, T0, CF.STALE_MACRO) is None
    assert CF.current(monthly([5.0] * 3), T0, CF.STALE_MACRO) == 5.0


def test_rating_downgrade_and_previous():
    idx = pd.DatetimeIndex([T0 - pd.Timedelta(days=400), T0 - pd.Timedelta(days=10)])
    sp = pd.DataFrame({'value': [21.0, 20.0], 'outlook': [0.0, 0.0]}, index=idx)
    r = CF.rating_state({'sp': sp}, T0)
    assert r['signal'] == CF.BEAR and 'DOWNGRADE' in r['text'] and '2.0 AA+' in r['text']
    assert r['prev'].startswith('1.0 AAA')
    assert CF.rating_state({'sp': sp}, T0 + pd.Timedelta(days=60))['signal'] == CF.OK


def test_notes():
    ev = pd.DataFrame({'iso3': ['JPN', 'USA'], 'name': ['Earthquake in Japan', 'x'], 'level': [3.0, 1.0],
                       'alert': ['Red', 'Green'], 'severity': ['M 7.1', 'M 5']},
                      index=pd.DatetimeIndex([T0 - pd.Timedelta(days=3)] * 2))
    assert CF.quake_note(ev, 'JPN', T0)['signal'] == CF.BEAR
    assert CF.quake_note(ev, 'USA', T0)['signal'] == CF.OK and CF.quake_note(ev, 'USA', T0)['text']
    cov = daily([0.1] * 100 + [0.5])
    assert CF.conflict_note(cov, T0)['signal'] == CF.BEAR


def test_history_from_prepared_series():
    econ = {'code': 'XX', 'name': 'Testland', 'iso3': 'XXX', 'etf': 'XX',
            'series': {'unemployment': 'fred:U', 'sahm': 'computed', 'cpi': 'fred:P@yoy'},
            'spreads': {'10yr − 3mo': 'oecd:XXX.IRLT - oecd:XXX.IR3TIB'},
            'vol': {'series': 'price:^V', 'label': 'v'}}
    raw = {'fred:U': monthly(np.linspace(4, 4.2, 30)), 'fred:P': monthly(np.linspace(100, 110, 30)),
           'oecd:XXX.IRLT': monthly([3.0] * 30), 'oecd:XXX.IR3TIB': monthly([3.5] * 30),
           'price:XX': daily(np.linspace(100, 120, 300)), 'price:^V': daily(np.linspace(30, 15, 300))}
    assert CF.parts_of(econ) == sorted(raw)
    data = {'series': CF.prepare(econ, raw)}
    days = pd.bdate_range(end=T0.normalize(), periods=5, tz='UTC') + pd.Timedelta(hours=22)
    out = CF.history(econ, data, days)
    last = out['flags'].iloc[-1]
    assert last['yield_curve'] == -0.5 and last['yield_curve_sig'] == CF.BEAR          # inverted: classic trigger
    assert last['unemployment_sig'] == CF.BEAR and last['unemployment_pct'] > 0.9      # highest yet: bearish
    assert last['vol_level'] < 0.3 and last['vol_level_sig'] == CF.BULL               # lowest volatility yet
    assert last['index_drop'] == 0.0 and last['index_drop_sig'] == CF.OK              # never a fall: mid-rank
    assert last['index_rise_sig'] == CF.BEAR      # a steady climb: each month's % rise is smaller than any before
    assert list(out['notes'].columns) == [k for k, _ in CF.NOTES] and len(out['flags']) == 5


def test_economies_file():
    path = os.path.join(os.path.dirname(__file__), 'economies.json')
    doc = json.load(open(path, encoding='utf-8'))
    codes = [e['code'] for e in doc['economies']]
    assert len(codes) == len(set(codes)) and 'US' in codes
    assert all(e['region'] in doc['regions'] for e in doc['economies'])


def test_news_note_surge_and_watch_status():
    asof = pd.Timestamp('2026-11-30 22:00', tz='UTC')
    base = pd.date_range(asof - pd.Timedelta(days=20), periods=20, freq='D')          # one headline a day
    burst = pd.date_range(asof - pd.Timedelta(hours=10), periods=8, freq='h')          # eight today
    idx = base.append(burst)
    heads = pd.DataFrame({'title': [f'h{i}' for i in range(len(idx))], 'source': 'Wire', 'link': '',
                          'kind': 'war'}, index=idx)
    n = CF.news_note(heads, asof)
    assert n['signal'] == CF.BEAR and n['text'].startswith('SURGE: ') and 'war' in n['text']
    calm = CF.news_note(heads.iloc[:20], asof)
    assert calm['signal'] == CF.OK
    ev = CF.evaluate({'spreads': {'10y-3m': -0.5}}, {'rating': {'text': '', 'signal': CF.OK}}, watch=True)
    assert ev['status'] == 2.0 and ev['bear'] == 1.0
    ev = CF.evaluate({'spreads': {'10y-3m': 1.0}}, {'news': {'text': '', 'signal': CF.BEAR}}, watch=True)
    assert ev['status'] == -2.0


def test_a_crisis_note_is_active_only_with_an_article_in_48_hours():
    import pandas as pd
    from hub_services.source_manager.databot import crisis_flags as CF
    asof = pd.Timestamp('2026-12-01 22:00', tz='UTC')
    heads = pd.DataFrame({'kind': ['war', 'pandemic'], 'title': ['a', 'b']},
                         index=pd.DatetimeIndex([asof - pd.Timedelta(hours=5), asof - pd.Timedelta(days=4)]))
    notices = pd.DataFrame({'title': ['Influenza A(H5N1) - United States of America']},
                           index=pd.DatetimeIndex([asof - pd.Timedelta(days=7)]))
    us = {'name': 'United States', 'who_names': ['United States of America']}
    assert CF.has_article(heads, notices, us, 'war', asof)
    assert not CF.has_article(heads, notices, us, 'pandemic', asof)          # its article and notice are too old
    assert CF.has_article(heads, notices.set_axis([asof - pd.Timedelta(hours=3)]), us, 'pandemic', asof)
    notes = {'outbreak': {'signal': CF.BEAR, 'active': False}}
    assert CF.evaluate({}, notes)['status'] != -2.0
    notes['outbreak']['active'] = True
    assert CF.evaluate({}, notes)['status'] == -2.0
