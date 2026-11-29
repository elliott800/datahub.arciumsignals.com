"""
Read the tick recorder's files and build tick bars.

    ticks = read_ticks('EUR_USD', '2026-11-02', '2026-11-03')     # one row per tick, UTC index
    bars = tick_bars(ticks, 100)                                  # one bar per 100 ticks

    python -m hub_services.common.ticks bars EUR_USD 100 --start 2026-11-02 [--end ...] [--csv out.csv]
    python -m hub_services.common.ticks info                      # instruments, days and tick counts

A tick is one quote change from OANDA (FX has no traded volume, so the tick count is the activity
measure). Bars are built on the mid price; each bar also keeps the closing bid/ask, the mean and
max spread and the mean top-of-book liquidity.
"""
from __future__ import annotations

import argparse
import glob
import os
import sys
from datetime import date, datetime, timedelta, timezone

import pandas as pd

DATA_ROOT = os.path.join(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))), 'data', 'ticks')


def _days(start, end) -> list[str]:
    d0 = pd.Timestamp(start).date()
    d1 = pd.Timestamp(end).date() if end is not None else datetime.now(timezone.utc).date()
    return [(d0 + timedelta(days=i)).isoformat() for i in range((d1 - d0).days + 1)]


def read_ticks(instrument: str, start, end=None, connection: str = 'oanda_practice',
               root: str = DATA_ROOT) -> pd.DataFrame:
    """Every recorded tick in [start, end] (UTC days, inclusive), time-indexed, with bid/ask,
    mid, spread and every recorded depth level. Empty frame when nothing was recorded."""
    frames = []
    for day in _days(start, end):
        path = os.path.join(root, connection, instrument, f'{day}.csv.gz')
        if os.path.exists(path):
            frames.append(pd.read_csv(path, compression='gzip'))
    if not frames:
        return pd.DataFrame(columns=['bid', 'ask', 'mid', 'spread'])
    df = pd.concat(frames, ignore_index=True).sort_values('ts_us', kind='stable')
    df.index = pd.DatetimeIndex(pd.to_datetime(df.pop('ts_us'), unit='us', utc=True), name='time')
    df['bid'], df['ask'] = df['bid1'], df['ask1']
    df['mid'] = (df['bid'] + df['ask']) / 2
    df['spread'] = df['ask'] - df['bid']
    return df


def tick_bars(ticks: pd.DataFrame, n: int, tradeable_only: bool = True) -> pd.DataFrame:
    """One bar per `n` ticks (the last, partial bar is dropped). Indexed by the bar's last tick."""
    if n < 1:
        raise ValueError('n must be at least 1')
    t = ticks
    if tradeable_only and 'tradeable' in t:
        t = t[t['tradeable'] == 1]
    full = (len(t) // n) * n
    if full == 0:
        return pd.DataFrame(columns=['open', 'high', 'low', 'close', 'ticks', 'bid', 'ask',
                                     'spread_mean', 'spread_max', 'bid_liq', 'ask_liq', 'start'])
    t = t.iloc[:full]
    g = pd.Series(range(full), index=t.index) // n
    grp = t.groupby(g.values)
    bars = pd.DataFrame({
        'open': grp['mid'].first().values,
        'high': grp['mid'].max().values,
        'low': grp['mid'].min().values,
        'close': grp['mid'].last().values,
        'ticks': n,
        'bid': grp['bid'].last().values,
        'ask': grp['ask'].last().values,
        'spread_mean': grp['spread'].mean().values,
        'spread_max': grp['spread'].max().values,
        'bid_liq': grp['bid1_liq'].mean().values if 'bid1_liq' in t else float('nan'),
        'ask_liq': grp['ask1_liq'].mean().values if 'ask1_liq' in t else float('nan'),
        'start': t.index[::n],
    }, index=pd.DatetimeIndex(t.index[n - 1::n], name='time'))
    return bars


def info(connection: str = 'oanda_practice', root: str = DATA_ROOT) -> pd.DataFrame:
    rows = []
    for path in sorted(glob.glob(os.path.join(root, connection, '*', '*.csv.gz'))):
        inst, day = os.path.basename(os.path.dirname(path)), os.path.basename(path)[:10]
        rows.append({'instrument': inst, 'day': day, 'ticks': len(pd.read_csv(path, compression='gzip', usecols=['ts_us'])),
                     'bytes': os.path.getsize(path)})
    return pd.DataFrame(rows)


def main(argv=None) -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest='cmd', required=True)
    b = sub.add_parser('bars', help='build tick bars')
    b.add_argument('instrument')
    b.add_argument('n', type=int)
    b.add_argument('--start', default=date.today().isoformat())
    b.add_argument('--end')
    b.add_argument('--connection', default='oanda_practice')
    b.add_argument('--csv')
    i = sub.add_parser('info', help='what has been recorded')
    i.add_argument('--connection', default='oanda_practice')
    a = ap.parse_args(argv)
    if a.cmd == 'info':
        print(info(a.connection).to_string(index=False) or 'No ticks recorded yet.')
        return
    bars = tick_bars(read_ticks(a.instrument, a.start, a.end, a.connection), a.n)
    if a.csv:
        bars.to_csv(a.csv)
        print(f'{len(bars)} bars -> {a.csv}')
    else:
        print(bars.tail(20).to_string() if len(bars) else 'No complete bars in that range.')


if __name__ == '__main__':
    sys.exit(main())
