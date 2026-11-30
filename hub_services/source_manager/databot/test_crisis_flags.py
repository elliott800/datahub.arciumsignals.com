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


def test_evaluate_matches_the_sheet_rules():
    ev = CF.evaluate({'spreads': {'10y-2y': 0.42, '2y-3m': 0.1}, 'capacity': 76.3, 'index_drop': -0.007, 'sahm': 0.0,
                      'put_call': 0.60, 'gdp_change': 1.39, 'transport': -0.02, 'gdp_growth': 2.2,
                      'unemployment': 4.2, 'index_rise': 0.035, 'vol_level': 0.33, 'vol_change': -0.04,
                      'cpi': 3.0, 'ppi': 7.0})
    s = ev['signals']
    assert s['yield_curve'] == CF.BULL and s['put_call'] == CF.BEAR and s['unemployment'] == CF.BULL
    assert s['gdp_growth'] == CF.OK and s['cpi'] == CF.BULL and s['ppi'] == CF.BEAR
    assert math.isnan(s['export_move'])                      # no figure: n/a, not counted
    assert ev['bull'] == 3 and ev['bear'] == 2 and ev['status'] == 0.0      # net 1/5 = 20%: within the band


def test_weights_and_crisis_news():
    ev = CF.evaluate({'gdp_growth': 3.0, 'gdp_change': -2.0})
    assert ev['bull'] == 2 and ev['bear'] == 2                # both count double
    ev = CF.evaluate({'gdp_growth': 3.0}, {'quake': {'text': 'x', 'signal': CF.BEAR}})
    assert ev['status'] == -2.0                               # any crisis news: Crisis warning


def test_overheating_and_importer_oil():
    ev = CF.evaluate({'capacity': 92.0, 'cpi': 3.0})
    assert ev['signals']['capacity'] == CF.BEAR and ev['signals']['cpi'] == CF.OK
    ev = CF.evaluate({'export_move': 0.12, 'export_side': 'importer'})
    assert ev['signals']['export_move'] == CF.BEAR
    ev = CF.evaluate({'export_move': 0.12, 'export_side': 'exporter'})
    assert ev['signals']['export_move'] == CF.BULL


def test_series_helpers():
    px = daily([100] * 30 + [94, 95, 99])
    assert round(CF.worst_day(px, 21), 3) == -0.06
    assert round(CF.rise_from_low(px, 21), 4) == round(99 / 94 - 1, 4)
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
    assert last['yield_curve'] == -0.5 and last['yield_curve_sig'] == CF.BEAR
    assert last['unemployment_sig'] == CF.BULL and last['vol_level_sig'] == CF.OK      # lowest ever: extreme, neutral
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
