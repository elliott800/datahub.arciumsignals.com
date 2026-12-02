"""Tests for the seasonal table bot's calculation and its 00:00 Rome schedule (made-up closes, no database)."""
from __future__ import annotations

import math
from datetime import date, datetime, timezone

from hub_services.source_manager import market_hours
from hub_services.source_manager.databot import seasonal_table


def ms(y: int, m: int, d: int) -> int:
    return int(datetime(y, m, d, tzinfo=timezone.utc).timestamp() * 1000)


def monthly(years: range, ret: float) -> list[list]:
    """Closes on the 1st, 10th and 20th of each month growing by `ret` a month (the 20th is the month end)."""
    out, v = [], 100.0
    for y in years:
        for m in range(1, 13):
            v *= 1 + ret
            out += [[ms(y, m, 1), v], [ms(y, m, 10), v], [ms(y, m, 20), v]]
    return out


def test_month_stats_over_completed_years_only():
    pts = monthly(range(2010, 2024), 0.01)
    pts += [[ms(2024, 1, 5), pts[-1][1] * 0.5]]          # this year's January halves: not in the stats
    r = seasonal_table.row(pts, date(2024, 1, 6))
    assert r['years'] == 13 and r['m01_n'] == 13 and r['m02_n'] == 14
    assert r['m01_up'] == 1 and math.isclose(r['m01_mean'], 0.01) and r['m01_std'] < 1e-12
    assert math.isclose(r['ty01'], -0.5) and r['partial'] == 1


def test_this_year_partial_month_and_ytd():
    pts = monthly(range(2010, 2024), 0.01)
    last = pts[-1][1]
    pts += [[ms(2024, 1, 20), last * 1.10], [ms(2024, 2, 7), last * 1.21]]
    r = seasonal_table.row(pts, date(2024, 2, 8))
    assert math.isclose(r['ty01'], 0.10) and math.isclose(r['ty02'], 0.10) and 'ty03' not in r
    assert r['partial'] == 2                               # February is still running
    assert math.isclose(r['ytd'], 0.21) and math.isclose(r['avg_ytd'], 1.01 ** 2 - 1)
    assert r['last_close'] == ms(2024, 2, 7) / 1000
    assert seasonal_table.row(pts, date(2024, 3, 1))['partial'] == 0


def test_too_little_history():
    assert seasonal_table.row(monthly(range(2020, 2021), 0.01), date(2021, 1, 1)) is None


def test_splice_scales_older_years_onto_recent():
    older = [[ms(2020, 1, d), 50.0] for d in range(1, 29)]
    recent = [[ms(2020, 1, 15), 100.0], [ms(2020, 1, 16), 101.0]]
    out = seasonal_table.splice_history(recent, older)
    assert out[0] == [ms(2020, 1, 1), 100.0] and out[-2:] == recent
    assert seasonal_table.splice_history(recent, []) == recent


def test_rome_midnight_session():
    winter = datetime(2026, 1, 15, 12, tzinfo=timezone.utc)
    assert market_hours.last_rome_midnight(winter) == datetime(2026, 1, 14, 23, tzinfo=timezone.utc)
    assert market_hours.seconds_until_next('rome_midnight', winter) == 11 * 3600
    summer = datetime(2026, 7, 15, 12, tzinfo=timezone.utc)
    assert market_hours.seconds_until_next('rome_midnight', summer) == 10 * 3600
    spring = datetime(2026, 3, 28, 23, 30, tzinfo=timezone.utc)    # 00:30 Rome on the day the clocks go forward
    assert market_hours.next_rome_midnight(spring) == datetime(2026, 3, 29, 22, tzinfo=timezone.utc)
    assert market_hours.seconds_until_open('rome_midnight', winter) == 0
