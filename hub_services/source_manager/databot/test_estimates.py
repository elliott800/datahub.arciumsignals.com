"""Earnings estimates: Yahoo's tables -> recorded frames -> the four series per announcement.

    python -m pytest hub_services/source_manager/databot/test_estimates.py -q
"""
import math

import pandas as pd

from hub_services.source_manager.broker.yahoo_source_api import earnings_frames
from hub_services.source_manager.databot import estimates

NY = 'America/New_York'
NOW = pd.Timestamp('2026-11-29 15:00', tz='UTC')


def yahoo_tables():
    dates = pd.DataFrame({'EPS Estimate': [4.85, 4.72, 4.24], 'Reported EPS': [float('nan'), 4.89, 4.74],
                          'Surprise(%)': [float('nan'), 3.59, 11.81]},
                         index=pd.DatetimeIndex(['2027-01-27 16:00', '2026-10-28 16:00', '2026-07-29 16:00']).tz_localize(NY))
    trend = pd.DataFrame({'current': [4.85, 4.94, 20.0, 24.2], '7daysAgo': [4.86, 4.94, 20.0, 24.2],
                          '30daysAgo': [4.82, 4.89, 19.8, 23.7], '60daysAgo': [4.82, 4.89, 19.8, 23.7],
                          '90daysAgo': [4.83, 4.88, 19.8, 23.6], 'currency': ['USD'] * 4},
                         index=['0q', '+1q', '0y', '+1y'])
    est = pd.DataFrame({'avg': [4.85, 4.94], 'numberOfAnalysts': [24, 24]}, index=['0q', '+1q'])
    return dates, trend, est


def test_earnings_frames_keep_past_announcements_and_snapshot_the_trend():
    fr = earnings_frames(*yahoo_tables(), now=NOW)
    a = fr['announcements']
    assert len(a) == 2 and str(a.index.tz) == 'UTC'               # the upcoming one isn't an announcement yet
    assert a.loc[pd.Timestamp('2026-10-28 20:00', tz='UTC'), 'eps_actual'] == 4.89
    t = fr['trend'].iloc[0]
    assert t['eps_0q'] == 4.85 and t['eps_0q_30d'] == 4.82 and t['eps_1q'] == 4.94 and t['analysts_0q'] == 24
    assert pd.Timestamp(t['next_announcement'], unit='s', tz='UTC') == pd.Timestamp('2027-01-27 21:00', tz='UTC')


def snaps(rows):
    return pd.DataFrame([r for _, r in rows], index=pd.DatetimeIndex([pd.Timestamp(t, tz='UTC') for t, _ in rows]))


def test_four_series_from_snapshots():
    when = pd.Timestamp('2027-01-27 21:00', tz='UTC')
    nxt = (when - pd.Timestamp(0, tz='UTC')).total_seconds()
    ann = pd.DataFrame({'eps_estimate': [4.85], 'eps_actual': [5.00]}, index=pd.DatetimeIndex([when]))
    trend = snaps([
        ('2026-12-28 15:00', {'eps_0q': 4.80, 'eps_0q_30d': 4.70, 'eps_1q': 4.90, 'next_announcement': nxt}),
        ('2027-01-27 15:00', {'eps_0q': 4.85, 'eps_0q_30d': 4.81, 'eps_1q': 4.95, 'next_announcement': nxt}),
        ('2027-01-28 15:00', {'eps_0q': 4.97, 'eps_0q_30d': 4.90, 'eps_1q': 5.10, 'next_announcement': nxt + 8e6}),
    ])
    r = estimates.build(ann, trend).iloc[0]
    assert r['estimate_at_announcement'] == 4.85 and r['actual'] == 5.00
    assert r['estimate_1m_before'] == 4.80          # the snapshot taken a month before
    assert r['next_q_estimate'] == 4.95             # the last snapshot before the announcement, not the one after
    assert math.isclose(r['surprise'], 0.15) and math.isclose(r['revision_1m'], 0.05)


def test_month_before_falls_back_to_the_30_day_column():
    when = pd.Timestamp('2027-01-27 21:00', tz='UTC')
    ann = pd.DataFrame({'eps_estimate': [4.85], 'eps_actual': [5.0]}, index=pd.DatetimeIndex([when]))
    trend = snaps([('2027-01-26 15:00', {'eps_0q': 4.85, 'eps_0q_30d': 4.81, 'eps_1q': 4.95})])
    assert estimates.build(ann, trend).iloc[0]['estimate_1m_before'] == 4.81


def test_history_before_snapshots_leaves_them_empty():
    ann = pd.DataFrame({'eps_estimate': [0.21], 'eps_actual': [0.28]},
                       index=pd.DatetimeIndex([pd.Timestamp('2002-10-17 20:00', tz='UTC')]))
    r = estimates.build(ann, None).iloc[0]
    assert r['actual'] == 0.28 and math.isnan(r['estimate_1m_before']) and math.isnan(r['next_q_estimate'])
