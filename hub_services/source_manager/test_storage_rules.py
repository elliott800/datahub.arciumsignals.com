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
