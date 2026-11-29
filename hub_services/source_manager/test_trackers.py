"""Tracker rules (no database): settings -> category members, and a category's symbols.

    python -m pytest hub_services/source_manager/test_trackers.py -q
"""
from hub_services.source_manager import trackers
from hub_services.source_manager.broker.yahoo_source_api import OptionsApi

HOLD = {'DIA': ['AAPL', 'GS', 'MSFT', 'UNH'], 'QQQ': ['AAPL', 'MSFT', 'NVDA', 'AMZN', 'META']}
top = lambda fund, n: HOLD[fund][:n]                                  # noqa: E731
members_of = lambda name: HOLD[name]                                  # noqa: E731
rows = lambda ms: [{'member': m, 'member_type': t} for m, t, _ in ms]  # noqa: E731


def test_category_members_from_settings():
    assert trackers.category_members('dia', {'holdings': 'all'}) == [('DIA', 'list', 'etfs')]
    assert trackers.category_members('QQQ', {'holdings': 10}) == [('QQQ#10', 'top', 'etfs')]
    assert trackers.category_members('uvxy', {'fund': True}) == [('UVXY', 'symbol', 'etfs')]
    assert trackers.list_name('Options', 'spy') == 'Options: SPY'


def test_symbols_from_lists_tops_symbols_and_excludes():
    assert trackers.symbols(rows(trackers.category_members('DIA', {'holdings': 'all'})), members_of, top) == {'AAPL', 'GS', 'MSFT', 'UNH'}
    assert trackers.symbols(rows(trackers.category_members('QQQ', {'holdings': 2})), members_of, top) == {'AAPL', 'MSFT'}
    ms = [{'member': 'DIA', 'member_type': 'list'}, {'member': 'QQQ#3', 'member_type': 'top'},
          {'member': 'tsla', 'member_type': 'symbol'}, {'member': 'GS', 'member_type': 'exclude'}]
    assert trackers.symbols(ms, members_of, top) == {'AAPL', 'MSFT', 'UNH', 'NVDA', 'TSLA'}


def test_yahoo_chain_takes_all_expiries():
    spec = OptionsApi(parent=None).keys()['chain']
    assert spec.validate_params({'ticker': 'AAPL', 'expiries': 'all'}) == []
    assert spec.validate_params({'ticker': 'AAPL', 'expiries': 3}) == []
    assert spec.resolve_path({'ticker': 'AAPL', 'expiries': 'all'}, 'data/yahoo').endswith('options/AAPL/all')


def test_lists_of_a_renamed_tracker_are_orphans():
    cfg = {'_options': 'note', 'Options 4h': {}, 'Options': {}}
    names = ['Options 4h: SPY', 'Options: SPY', 'Options 5m: SPY', 'Options 5m: QQQ']
    assert trackers.orphans(cfg, names) == ['Options 5m: QQQ', 'Options 5m: SPY']
