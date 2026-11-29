"""Tick recorder, tick bars and OANDA book snapshots, offline.

    python -m pytest -q hub_services/tick_recorder/test_tick_recorder.py
"""
import gzip
import os
import sys
from datetime import datetime, timezone

import pandas as pd
import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

from hub_services.common.ticks import read_ticks, tick_bars  # noqa: E402
from hub_services.tick_recorder.tick_recorder import append_rows, columns, parse_time_us, tick_row  # noqa: E402


def msg(t, bid, ask, levels=1, tradeable=True, inst='EUR_USD'):
    return {'type': 'PRICE', 'instrument': inst, 'time': t, 'tradeable': tradeable,
            'bids': [{'price': f'{bid - i * 0.0001:.5f}', 'liquidity': 1_000_000 * (i + 1)} for i in range(levels)],
            'asks': [{'price': f'{ask + i * 0.0001:.5f}', 'liquidity': 1_000_000 * (i + 1)} for i in range(levels)]}


def test_time_keeps_microseconds():
    us = parse_time_us('2026-11-02T13:45:01.123456789Z')
    assert us % 1_000_000 == 123456
    assert datetime.fromtimestamp(us // 1_000_000, tz=timezone.utc) == datetime(2026, 11, 2, 13, 45, 1, tzinfo=timezone.utc)
    assert parse_time_us('2026-11-02T13:45:01Z') % 1_000_000 == 0


def test_row_pads_missing_depth_levels():
    row = tick_row(msg('2026-11-02T13:45:01.5Z', 1.1, 1.1002, levels=2), depth=4)
    assert len(row) == len(columns(4))
    assert row[1:5] == ['1.10000', 1_000_000, '1.10020', 1_000_000]
    assert row[9:17] == [''] * 8          # levels 3 and 4 absent
    assert row[-1] == 1


def test_files_split_by_utc_day_and_stay_readable_after_several_flushes(tmp_path):
    root = str(tmp_path)
    t = ['2026-11-02T23:59:59.9Z', '2026-11-03T00:00:00.1Z', '2026-11-03T00:00:01Z']
    append_rows(root, 'oanda_practice', 'EUR_USD', [tick_row(msg(t[0], 1.1, 1.1002), 2)], 2)
    append_rows(root, 'oanda_practice', 'EUR_USD', [tick_row(msg(x, 1.1, 1.1002), 2) for x in t[1:]], 2)
    append_rows(root, 'oanda_practice', 'EUR_USD', [tick_row(msg('2026-11-03T00:00:02Z', 1.1, 1.1002), 2)], 2)
    day1 = os.path.join(root, 'oanda_practice', 'EUR_USD', '2026-11-02.csv.gz')
    day2 = os.path.join(root, 'oanda_practice', 'EUR_USD', '2026-11-03.csv.gz')
    assert len(pd.read_csv(day1, compression='gzip')) == 1
    text = gzip.open(day2, 'rt').read()
    assert text.count('ts_us') == 1        # one header across appended gzip members
    assert len(pd.read_csv(day2, compression='gzip')) == 3


def test_tick_bars_ohlc_spread_and_partial_bar_dropped(tmp_path):
    root = str(tmp_path)
    mids = [1.1000, 1.1004, 1.0998, 1.1001, 1.1006, 1.1003, 1.1010]
    rows = [tick_row(msg(f'2026-11-02T10:00:0{i}Z', m - 0.0001, m + 0.0001, tradeable=True), 1) for i, m in enumerate(mids)]
    append_rows(root, 'oanda_practice', 'EUR_USD', rows, 1)
    ticks = read_ticks('EUR_USD', '2026-11-02', '2026-11-02', root=root)
    assert len(ticks) == 7
    bars = tick_bars(ticks, 3)
    assert len(bars) == 2                  # 7 ticks -> two full bars of 3
    first = bars.iloc[0]
    assert first['open'] == pytest.approx(1.1000) and first['close'] == pytest.approx(1.0998)
    assert first['high'] == pytest.approx(1.1004) and first['low'] == pytest.approx(1.0998)
    assert first['spread_mean'] == pytest.approx(0.0002)
    assert bars.index[0] == pd.Timestamp('2026-11-02T10:00:02Z')
    assert bars['start'].iloc[1] == pd.Timestamp('2026-11-02T10:00:03Z')


def test_non_tradeable_ticks_are_left_out_of_bars(tmp_path):
    root = str(tmp_path)
    rows = [tick_row(msg(f'2026-11-02T10:00:0{i}Z', 1.1, 1.1002, tradeable=(i != 1)), 1) for i in range(4)]
    append_rows(root, 'oanda_practice', 'EUR_USD', rows, 1)
    bars = tick_bars(read_ticks('EUR_USD', '2026-11-02', '2026-11-02', root=root), 3)
    assert len(bars) == 1 and bars.index[0] == pd.Timestamp('2026-11-02T10:00:03Z')


def test_nothing_recorded_gives_empty_frames(tmp_path):
    ticks = read_ticks('EUR_USD', '2026-11-02', '2026-11-02', root=str(tmp_path))
    assert ticks.empty and tick_bars(ticks, 10).empty


class _FakeApi:
    def __init__(self, book):
        self.book = book

    def request(self, req):
        return {'orderBook': self.book, 'positionBook': self.book}


def _connector(book):
    from hub_services.source_manager.broker.oanda_source_api import OandaConnector
    c = OandaConnector.__new__(OandaConnector)
    c._api = _FakeApi(book)
    return c


BOOK = {'time': '2026-11-02T10:20:00Z', 'price': '1.10000', 'bucketWidth': '0.00050',
        'buckets': [{'price': p, 'longCountPercent': '0.5', 'shortCountPercent': '0.4'}
                    for p in ('0.00000', '1.05000', '1.09950', '1.10050', '1.20000')]}


def test_book_snapshot_keeps_buckets_near_the_price():
    df = _connector(BOOK).fetch('orderbook', {'instrument': 'EUR_USD'}, None)
    assert list(df.columns) == ['price', 'bucket_width', 'buckets']
    assert df.index[0] == pd.Timestamp('2026-11-02T10:20:00Z')
    assert [b[0] for b in df['buckets'].iloc[0]] == [1.0995, 1.1005]   # +/-3% window


def test_book_snapshot_not_repeated():
    since = datetime(2026, 11, 2, 10, 20, tzinfo=timezone.utc)
    assert _connector(BOOK).fetch('positionbook', {'instrument': 'EUR_USD'}, since).empty
