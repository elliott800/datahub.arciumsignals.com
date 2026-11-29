"""Data Hub bot: tick series of a stock's 8-K, Form 4 and 13D filings, from the EDGAR filings the warehouse records.

One row per filing, stamped when EDGAR accepted it (its tick). Every column is a number, so each is its own series:
  8-K   filing = 1, item_<n> = 1 for each item it reports (item_2_02 results, item_5_02 officers, ...), event_<name> = 1
        for the events read from it (earnings, dividend, special_dividend, merger_acquisition, legal, ...)
  4     the insider's trade: buy_shares, buy_value, sell_shares, sell_value, net_shares, net_value, and officer, director,
        ten_percent_owner = 1 by the filer's role
  13D   filing = 1, amendment = 1 for a 13D/A: someone crossing 5% with intent to influence the company
"""
from __future__ import annotations

import re

import pandas as pd

FORMS = {'8-K': ('8-K', '8-K/A'), '4': ('4', '4/A'), '13D': ('SC 13D', 'SC 13D/A', 'SCHEDULE 13D', 'SCHEDULE 13D/A')}
ITEMS_8K = ['1.01', '1.02', '1.03', '1.04', '1.05', '2.01', '2.02', '2.03', '2.04', '2.05', '2.06', '3.01', '3.02', '3.03',
            '4.01', '4.02', '5.01', '5.02', '5.03', '5.04', '5.05', '5.06', '5.07', '5.08', '7.01', '8.01', '9.01']
EVENTS_8K = ['material_transaction', 'merger_acquisition', 'earnings', 'bankruptcy', 'special_dividend', 'dividend', 'legal']
FORM4 = ['buy_shares', 'buy_value', 'sell_shares', 'sell_value', 'net_shares', 'net_value', 'officer', 'director',
         'ten_percent_owner']


def _num(v) -> float:
    try:
        return float(v)
    except (TypeError, ValueError):
        return 0.0


def _row_8k(d: dict) -> dict:
    items = {i.strip() for i in str(d.get('items') or '').split(',') if i.strip()}
    events = {e.strip() for e in re.split(r'[,\s]+', str(d.get('events') or '')) if e.strip()}
    row = {'filing': 1.0}
    row.update({f"item_{i.replace('.', '_')}": float(i in items) for i in ITEMS_8K})
    row.update({f'event_{e}': float(e in events) for e in EVENTS_8K})
    return row


def _row_4(d: dict) -> dict:
    role = str(d.get('role') or '').lower()
    bs, bv, ss, sv = (_num(d.get(k)) for k in ('buy_shares', 'buy_value', 'sell_shares', 'sell_value'))
    return {'buy_shares': bs, 'buy_value': bv, 'sell_shares': ss, 'sell_value': sv, 'net_shares': bs - ss, 'net_value': bv - sv,
            'officer': float('officer' in role), 'director': float('director' in role),
            'ten_percent_owner': float('10%' in role or 'ten percent' in role)}


def _row_13d(d: dict) -> dict:
    return {'filing': 1.0, 'amendment': float(str(d.get('form', '')).upper().endswith('/A'))}


BUILD = {'8-K': _row_8k, '4': _row_4, '13D': _row_13d}


def ticks(records: list[dict]) -> dict[str, pd.DataFrame]:
    """records: [{'time': acceptance time, 'data': the stored filing}] -> {'8-K' | '4' | '13D': frame}, each indexed by
    acceptance time (filings accepted in the same instant are a microsecond apart, in order)."""
    by: dict[str, list[tuple[pd.Timestamp, dict]]] = {k: [] for k in FORMS}
    for r in records:
        form = str((r.get('data') or {}).get('form', '')).upper()
        kind = next((k for k, forms in FORMS.items() if form in forms), None)
        if kind and r.get('time') is not None:
            by[kind].append((pd.Timestamp(r['time']).tz_convert('UTC'), BUILD[kind](r['data'])))
    out = {}
    for kind, rows in by.items():
        if not rows:
            continue
        rows.sort(key=lambda x: x[0])
        idx = pd.DatetimeIndex([t for t, _ in rows])
        idx = idx + pd.to_timedelta(pd.Series(idx).groupby(idx).cumcount().to_numpy(), unit='us')
        out[kind] = pd.DataFrame([r for _, r in rows], index=pd.DatetimeIndex(idx, name='accepted')).astype('float64')
    return out
