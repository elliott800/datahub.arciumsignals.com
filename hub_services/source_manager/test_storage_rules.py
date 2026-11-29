"""History rules: minute bars and everything slower are never trimmed or expired; only sub-minute
bars can be cut to fit the disk; over budget only stops new intraday-bar hooks.

    python -m pytest hub_services/source_manager/test_storage_rules.py -q
"""
import json
import os

from hub_services.source_manager import storage
from hub_services.source_manager.source_manager import _intraday

SETTINGS = os.path.join(os.path.dirname(__file__), 'source_manager.settings')


def test_only_sub_minute_bars_are_trimmable():
    cfg = storage.settings_of(json.load(open(SETTINGS, encoding='utf-8')))
    assert set(cfg['trimmable_rates']) == {'S5', 'S10', 'S15', 'S30'}
    assert not {'M1', 'M5', 'H1', 'D', 'W', 'M'} & set(cfg['trimmable_rates'])


def test_no_watchlist_bars_expire():
    wl = json.load(open(SETTINGS, encoding='utf-8')).get('watchlist') or {}
    assert not wl.get('retention_days')


def test_over_budget_only_blocks_intraday_bars():
    assert all(_intraday(r) for r in ('S5', 'M1', 'M30', 'H1', 'H12'))
    assert not any(_intraday(r) for r in ('D', 'W', 'M', None, ''))


def test_runway_floor_is_two_years():
    cfg = storage.settings_of({'storage': {'min_runway_years': 0.5, 'horizon_years': 1}})
    assert cfg['min_runway_years'] == 2 and cfg['horizon_years'] == 2
    assert storage.settings_of({}, {'budget_gb': 70})['budget_gb'] == 70      # the database setting wins


def test_runway_years():
    GB = storage.GB
    lite = [(0.0, 1.0, GB, False)]                    # one stream growing 1 GB a year
    assert abs(storage.runway_years(0, lite, None, 3 * GB) - 3) < 0.01
    assert storage.runway_years(4 * GB, lite, None, 3 * GB) == 0.0
    assert storage.runway_years(0, [(0.0, 1.0, GB, True)], 1.0, 3 * GB) is None   # trimmed: stops at keep


def test_warning_under_the_minimum():
    assert storage.warning_for(None, 2) is None and storage.warning_for(2.5, 2) is None
    w = storage.warning_for(1.4, 2)
    assert w.startswith('You will run out of storage in less than 2 years') and '1.4 years' in w
    assert 'months' in storage.warning_for(0.5, 2)


def test_a_new_stream_shortens_the_runway():
    GB = storage.GB
    p = {'_lite': [(0.0, 1.0, GB, False)], '_other': 0.0, '_budget': 3 * GB, '_bpr': {'values': GB, 'ohlcv': GB},
         'keep_rows': None}
    assert abs(storage.runway_with(p, 'ohlcv', 2.0) - 1) < 0.01
