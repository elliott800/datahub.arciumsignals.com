"""One recorder per asset, and lists (funds, collections, Discord) as watchlists.

    python -m pytest hub_services/source_manager/test_lists.py -q
"""
import json
import os

from hub_services.source_manager.lists import canonical, expand, recorder_plan

SETTINGS = os.path.join(os.path.dirname(__file__), 'source_manager.settings')
LIVE = json.load(open(SETTINGS, encoding='utf-8'))['recorders']
# The preference rule itself, tested with a fixed table (the live settings may
# leave an asset class out so every source records it).
PREFS = {'stocks': [['webull_stocks', 'stocks.candles'], ['yahoo', 'stocks.candles']],
         'etfs': [['webull_stocks', 'etfs.candles'], ['yahoo', 'etfs.candles']],
         'fx': LIVE['fx']}


def hook(hid, conn, key, inst, enabled=True, bars=True, auto=False):
    return {'hook_id': hid, 'connection': conn, 'key': key, 'instrument': inst, 'enabled': enabled,
            'has_bars': bars, 'auto_disabled': auto}


def test_preferences_follow_the_owner_rules():
    # Nov 16: stocks and ETFs are recorded by Webull AND Yahoo; OANDA leads fx
    assert 'stocks' not in LIVE and 'etfs' not in LIVE
    assert LIVE['fx'][0] == ['oanda_practice', 'candles']


def test_one_name_per_asset_across_sources():
    assert canonical('crypto', 'BTC-USD') == canonical('crypto', 'BTCUSD') == 'BTCUSD'
    assert canonical('fx', 'eur_usd') == 'EUR_USD'


def test_preferred_source_with_bars_records_and_the_fallback_stops():
    plan = recorder_plan(PREFS, [hook('w', 'webull_stocks', 'stocks.candles', 'AAPL'),
                                 hook('y', 'yahoo', 'stocks.candles', 'AAPL')])
    assert plan['disable'] == ['y'] and plan['recorder'][('stocks', 'AAPL')] == 'webull_stocks'


def test_fallback_keeps_recording_until_the_preferred_source_has_bars():
    plan = recorder_plan(PREFS, [hook('w', 'webull_stocks', 'stocks.candles', 'AAPL', bars=False),
                                 hook('y', 'yahoo', 'stocks.candles', 'AAPL')])
    assert plan['disable'] == [] and plan['recorder'][('stocks', 'AAPL')] == 'yahoo'


def test_a_blocked_preferred_source_hands_back_to_the_fallback():
    # Webull's token lapsed: Yahoo hooks this rule turned off come back on
    plan = recorder_plan(PREFS, [hook('w', 'webull_stocks', 'stocks.candles', 'AAPL'),
                                 hook('y', 'yahoo', 'stocks.candles', 'AAPL', enabled=False, auto=True)],
                         blocked={'webull_stocks'})
    assert plan['enable'] == ['y'] and plan['disable'] == []


def test_oanda_records_fx_and_yahoo_keeps_pairs_oanda_lacks():
    plan = recorder_plan(PREFS, [hook('o', 'oanda_practice', 'candles', 'EUR_USD'),
                                 hook('y1', 'yahoo', 'fx.candles', 'EUR_USD'),
                                 hook('y2', 'yahoo', 'fx.candles', 'USD_INR')])
    assert plan['disable'] == ['y1']


def test_hooks_turned_off_by_hand_stay_off():
    plan = recorder_plan(PREFS, [hook('y', 'yahoo', 'stocks.candles', 'MSFT', enabled=False, auto=False)])
    assert plan['enable'] == []


def test_collections_record_their_etfs_and_funds_their_holdings():
    syms = expand({'Sector SPDRs': {'members': [{'member': 'XLK', 'member_type': 'list'}]},
                   'XLK': {'members': [{'member': 'AAPL', 'member_type': 'symbol', 'asset_kind': 'stocks'}]}})
    assert syms == {'Sector SPDRs': {'XLK': 'etfs'}, 'XLK': {'AAPL': 'stocks'}}


def test_discord_forum_assets_are_a_recorded_list():
    lst = json.load(open(SETTINGS, encoding='utf-8'))['lists']['Discord trading forums']
    assert set(lst['stocks'] + lst['etfs']) == {'DIA', 'AAPL', 'TSLA', 'USO', 'GLD', 'TLT', 'HYG'}
    assert lst.get('record', True)
