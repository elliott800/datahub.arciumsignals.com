import numpy as np
import pandas as pd
import pytest

# hub_collector.py isn't part of this repo: skip (rather than break the whole run) where it's missing.
_hc = pytest.importorskip('hub_collector', reason='hub_collector.py is not in this repo')
(CollectionSettings, LookbackRule, backfill, build_bars, merge_overlap, missing_bars, tick, to_close_times,
 update_derived) = (_hc.CollectionSettings, _hc.LookbackRule, _hc.backfill, _hc.build_bars, _hc.merge_overlap,
                    _hc.missing_bars, _hc.tick, _hc.to_close_times, _hc.update_derived)

MIN = pd.Timedelta(minutes=1)


def minutes(start, n, seed=1, price=1.0):
    """n 1-minute bars; `time` is the close, first close = start + 1 minute."""
    rng = np.random.default_rng(seed)
    closes = price + np.cumsum(rng.normal(0, 0.0003, n))
    opens = np.concatenate(([price], closes[:-1]))
    t = pd.Timestamp(start) + MIN * np.arange(1, n + 1)
    return pd.DataFrame({'time': t, 'open': opens, 'high': np.maximum(opens, closes) + 0.0001,
                         'low': np.minimum(opens, closes) - 0.0001, 'close': closes,
                         'volume': np.arange(1, n + 1, dtype=float)})


def feed(truth):
    """fetch(n): the last n complete bars up to the moment `clock['now']`."""
    clock = {'now': truth['time'].iloc[-1]}

    def fetch(n):
        avail = truth[truth['time'] <= clock['now']]
        return avail.tail(n)
    return fetch, clock


SETTINGS = CollectionSettings(derived_rates=('M5', 'H1'),
                              lookback_rules=(LookbackRule((0,), 0, 24, 4000),))


# ── merge ───────────────────────────────────────────────────────────────────

def test_merge_appends_only_what_was_not_stored():
    truth = minutes('2026-01-05 09:00', 100)
    stored, fetched = truth.iloc[:60], truth.iloc[40:100]
    res = merge_overlap(stored, fetched)
    assert res.overlap_found and res.appended == 40 and res.filled == 0
    assert res.overlap_time == truth['time'].iloc[59]
    assert res.frame['time'].is_unique and len(res.frame) == 100
    assert res.frame.equals(truth.reset_index(drop=True))


def test_merge_keeps_stored_rows_and_counts_mismatches():
    truth = minutes('2026-01-05 09:00', 20)
    changed = truth.iloc[10:].copy()
    changed.loc[changed.index[0], 'close'] += 0.01
    res = merge_overlap(truth.iloc[:15], changed)
    assert res.mismatches == 1
    assert res.frame.iloc[10]['close'] == truth.iloc[10]['close']


def test_merge_fills_holes_inside_stored_data():
    truth = minutes('2026-01-05 09:00', 30)
    stored = truth.drop(index=[10, 11, 12])
    res = merge_overlap(stored, truth)
    assert res.filled == 3 and res.appended == 0 and len(res.frame) == 30


def test_merge_without_overlap_does_nothing_unless_gap_allowed():
    truth = minutes('2026-01-05 09:00', 100)
    stored, fetched = truth.iloc[:30], truth.iloc[60:]
    res = merge_overlap(stored, fetched)
    assert not res.overlap_found and len(res.frame) == 30
    forced = merge_overlap(stored, fetched, allow_gap=True)
    assert forced.hole == (truth['time'].iloc[29], truth['time'].iloc[60]) and len(forced.frame) == 70


def test_naive_times_required():
    bad = minutes('2026-01-05 09:00', 3)
    bad['time'] = bad['time'].dt.tz_localize('UTC')
    with pytest.raises(ValueError, match='tz-naive'):
        merge_overlap(None, bad)


# ── settings ────────────────────────────────────────────────────────────────

def test_lookback_depends_on_day_and_time():
    s = CollectionSettings(lookback_rules=(LookbackRule((0,), 0, 9, 4000), LookbackRule((6,), 17, 24, 3500)))
    assert s.lookback_minutes('2026-01-05 08:00') == 4000      # Monday morning
    assert s.lookback_minutes('2026-01-05 12:00') == 1000      # Monday afternoon: default
    assert s.lookback_minutes('2026-01-04 18:00') == 3500      # Sunday evening
    assert s.lookback_minutes('2026-01-07 12:00') == 1000
    assert CollectionSettings(max_lookback=500).lookback_minutes('2026-01-07') == 500
    with pytest.raises(ValueError):
        CollectionSettings(derived_rates=('D',))


def test_missing_bars():
    assert missing_bars(pd.Timestamp('2026-01-05 09:00'), '2026-01-05 09:05:30') == 5
    assert missing_bars(None, '2026-01-05 09:05') > 10 ** 6


# ── derived bars ────────────────────────────────────────────────────────────

def test_build_bars_ohlcv_and_completeness():
    truth = minutes('2026-01-05 09:00', 12)        # closes 09:01 .. 09:12
    bars = build_bars(truth, 'M5')
    assert list(bars['time']) == [pd.Timestamp('2026-01-05 09:05'), pd.Timestamp('2026-01-05 09:10')]
    first = truth.iloc[:5]
    row = bars.iloc[0]
    assert row['open'] == first['open'].iloc[0] and row['close'] == first['close'].iloc[-1]
    assert row['high'] == first['high'].max() and row['low'] == first['low'].min()
    assert row['volume'] == first['volume'].sum()


def test_incremental_update_equals_full_rebuild():
    truth = minutes('2026-01-05 09:00', 300)
    derived = build_bars(truth.iloc[:137], 'M5')
    updated = update_derived(derived, truth.iloc[:250], 'M5', truth['time'].iloc[137])
    updated = update_derived(updated, truth, 'M5', truth['time'].iloc[250])
    assert updated.equals(build_bars(truth, 'M5'))


def test_incomplete_bucket_before_a_session_gap_is_emitted_later():
    friday = minutes('2026-01-02 15:00', 120)                     # closes 15:01 .. 17:00
    sunday = minutes('2026-01-04 17:00', 90, seed=2)              # closes 17:01 .. 18:30
    all_min = pd.concat([friday, sunday]).reset_index(drop=True)
    derived = build_bars(friday, 'H4')                            # Friday's 16:00 bucket not complete
    derived = update_derived(derived, all_min, 'H4', sunday['time'].iloc[0])
    assert derived.equals(build_bars(all_min, 'H4'))
    assert pd.Timestamp('2026-01-02 20:00') in set(derived['time'])


# ── backfill ────────────────────────────────────────────────────────────────

def test_backfill_walks_the_whole_span_without_duplicates():
    truth = minutes('2026-01-05 00:00', 1500)

    def fetch_range(s, e):
        return truth[(truth['time'] > s) & (truth['time'] <= e)]
    out = backfill(fetch_range, '2026-01-05 00:00', truth['time'].iloc[-1], chunk_minutes=400)
    assert out.equals(truth.reset_index(drop=True))


# ── the minute tick ─────────────────────────────────────────────────────────

def test_tick_needs_backfill_when_empty():
    fetch, _ = feed(minutes('2026-01-05 09:00', 10))
    assert tick(None, {}, '2026-01-05 09:10', fetch, SETTINGS).action == 'needs_backfill'


def test_tick_collects_each_minute_and_builds_derived():
    truth = minutes('2026-01-05 09:00', 120)
    fetch, clock = feed(truth)
    clock['now'] = truth['time'].iloc[59]
    store = truth.iloc[:60]
    state = {'M5': build_bars(store, 'M5'), 'H1': build_bars(store, 'H1')}
    for i in range(60, 120):
        clock['now'] = truth['time'].iloc[i]
        res = tick(store, state, clock['now'], fetch, SETTINGS)
        assert res.action == 'collected' and res.appended == 1 and res.lag_bars == 0
        store, state = res.one_min, res.derived
    assert store.equals(truth.reset_index(drop=True))
    assert state['M5'].equals(build_bars(truth, 'M5')) and state['H1'].equals(build_bars(truth, 'H1'))


def test_tick_idle_when_nothing_new():
    truth = minutes('2026-01-05 09:00', 30)
    fetch, clock = feed(truth)
    res = tick(truth, {}, clock['now'], fetch, SETTINGS)
    assert res.action == 'idle' and res.appended == 0 and res.fetched_minutes == 3


def test_tick_catches_up_after_missed_minutes_with_the_scheduled_lookback():
    truth = minutes('2026-01-05 09:00', 600)
    fetch, clock = feed(truth)
    store = truth.iloc[:200]
    clock['now'] = truth['time'].iloc[420]
    seen = []
    res = tick(store, {'M5': build_bars(store, 'M5')}, clock['now'],
               lambda n: (seen.append(n), fetch(n))[1], SETTINGS)
    assert res.action == 'caught_up' and seen == [3, 4000] and res.fetched_minutes == 4000
    assert res.appended == 221 and res.lag_bars == 0       # Monday rule: 4000
    assert res.one_min.equals(truth.iloc[:421].reset_index(drop=True))
    assert res.derived['M5'].equals(build_bars(res.one_min, 'M5'))


def test_tick_default_lookback_on_other_days_widens_until_overlap():
    truth = minutes('2026-01-06 00:00', 3000)                 # Tuesday
    fetch, clock = feed(truth)
    store = truth.iloc[:100]
    clock['now'] = truth['time'].iloc[-1]
    seen = []
    res = tick(store, {}, clock['now'], lambda n: (seen.append(n), fetch(n))[1], SETTINGS)
    assert seen == [3, 1000, 2000, 4000] and res.action == 'caught_up'
    assert res.one_min.equals(truth.reset_index(drop=True))


def test_tick_records_a_hole_when_no_overlap_exists_within_the_cap():
    truth = minutes('2026-01-06 00:00', 3000)
    fetch, clock = feed(truth)
    store = truth.iloc[:10]
    capped = CollectionSettings(derived_rates=('M5',), max_lookback=1000)
    clock['now'] = truth['time'].iloc[-1]
    res = tick(store, {}, clock['now'], fetch, capped)
    assert res.action == 'gap_unclosed' and res.hole == (truth['time'].iloc[9], truth['time'].iloc[2000])
    assert len(res.one_min) == 10 + 1000


def test_adapter_open_times_become_naive_local_close_times():
    raw = pd.DataFrame({'time': ['2026-01-05T14:00:00.000000000Z', '2026-01-05T14:01:00.000000000Z'],
                        'open': [1.0, 1.0], 'high': [1.0, 1.0], 'low': [1.0, 1.0],
                        'close': [1.0, 1.0], 'volume': [1.0, 1.0]})
    out = to_close_times(raw)
    assert list(out['time']) == [pd.Timestamp('2026-01-05 09:01'), pd.Timestamp('2026-01-05 09:02')]
    assert out['time'].dt.tz is None
