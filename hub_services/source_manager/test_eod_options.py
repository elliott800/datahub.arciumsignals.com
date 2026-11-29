"""End-of-day options: the us_close session, and the expiry and strike limits on Yahoo option chains.
    python -m pytest hub_services/source_manager/test_eod_options.py -q"""
from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

import pandas as pd

from hub_services.source_manager import market_hours as m
from hub_services.source_manager.broker.yahoo_source_api import expiry_window, near_strikes

NY = ZoneInfo('America/New_York')


def at(*a):
    return datetime(*a, tzinfo=NY)


def due(t):
    return t + timedelta(seconds=m.seconds_until_open('us_close', t))


def next_after_run(t):
    return t + timedelta(seconds=m.seconds_until_next('us_close', t))


def test_waits_for_the_end_of_the_session():
    assert due(at(2026, 11, 30, 10, 0)) == at(2026, 11, 30, 16, 15)
    assert due(at(2026, 11, 27, 12, 0)) == at(2026, 11, 27, 13, 15)          # half day after Thanksgiving


def test_due_until_the_next_open():
    assert m.seconds_until_open('us_close', at(2026, 11, 30, 16, 20)) == 0
    assert m.seconds_until_open('us_close', at(2026, 11, 28, 4, 0)) == 0      # Saturday: Friday's end of day
    assert m.seconds_until_open('us_close', at(2026, 11, 30, 9, 0)) > 0       # Monday before the open: not Friday's


def test_next_run_is_the_next_trading_days_end():
    assert next_after_run(at(2026, 11, 30, 16, 20)) == at(2026, 12, 1, 16, 15)
    assert next_after_run(at(2026, 11, 25, 16, 20)) == at(2026, 11, 27, 13, 15)   # over the Thursday holiday
    assert next_after_run(at(2026, 12, 24, 13, 30)) == at(2026, 12, 28, 16, 15)   # over Christmas and the weekend


def test_other_sessions_unchanged():
    assert m.seconds_until_open('us_regular', at(2026, 11, 30, 10, 0)) == 0
    assert m.seconds_until_open(None) == 0
    assert m.seconds_until_next(None) is None and m.seconds_until_next('us_regular') is None


def test_expiry_window():
    ex = ['2026-11-30', '2026-12-02', '2027-06-18', '2028-11-17', '2028-12-15']
    assert expiry_window(ex, 4, 730, today=date(2026, 11, 28)) == ['2026-12-02', '2027-06-18', '2028-11-17']
    assert expiry_window(ex, None, None) == ex


def test_near_strikes():
    df = pd.DataFrame({'strike': [float(k) for k in range(50, 151)]})
    got = near_strikes(df, 100.4, 30)
    assert len(got) == 60 and got['strike'].min() == 71 and got['strike'].max() == 130
    assert len(near_strikes(df, 140.0, 30)) == 30 + 11                        # fewer above near the top
