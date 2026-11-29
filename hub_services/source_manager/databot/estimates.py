"""Earnings estimates per announcement, from what the Yahoo earnings hook recorded (pure, tested).

Inputs (yahoo.stocks.earnings.<ticker>):
  announcements  one row per past announcement, stamped at the announcement: eps_estimate (the consensus going in),
                 eps_actual (reported EPS), surprise_pct
  trend          one snapshot per fetch (daily): eps_0q (consensus for the quarter about to be reported) and its
                 values 7/30/60/90 days earlier (eps_0q_30d ...), eps_1q (the quarter after), next_announcement

Output, one row per announcement, stamped at the announcement:
  estimate_at_announcement   the consensus for the reported quarter when it was announced
  estimate_1m_before         the consensus for that quarter a month before the announcement
  actual                     the reported EPS
  next_q_estimate            the consensus for the following quarter as of the announcement
  surprise, surprise_pct     actual - estimate (and as % of |estimate|); revision_1m = estimate - estimate a month before

Yahoo keeps about 25 years of estimate and actual per announcement. The month-before and next-quarter estimates
come from the trend snapshots, so they exist only for announcements after the snapshots started; earlier rows
leave them empty (NaN) rather than guess.
"""
from __future__ import annotations

import numpy as np
import pandas as pd

COLUMNS = ['estimate_at_announcement', 'estimate_1m_before', 'actual', 'next_q_estimate',
           'surprise', 'surprise_pct', 'revision_1m']
PRE_WINDOW = pd.Timedelta(days=10)      # the last snapshot before an announcement must be this recent
MONTH = pd.Timedelta(days=30)
MONTH_SLACK = pd.Timedelta(days=5)      # a snapshot 25-35 days before counts as "a month before"
SAME_EVENT = pd.Timedelta(days=4)       # a snapshot's next_announcement this close means it was about this one


def _about(snaps: pd.DataFrame, when: pd.Timestamp) -> pd.DataFrame:
    """Snapshots whose next announcement was this one (or that didn't say)."""
    if 'next_announcement' not in snaps:
        return snaps
    nxt = pd.to_datetime(snaps['next_announcement'], unit='s', utc=True)
    return snaps[nxt.isna() | ((nxt - when).abs() <= SAME_EVENT)]


def build(ann: pd.DataFrame, trend: pd.DataFrame | None) -> pd.DataFrame:
    if ann is None or ann.empty:
        return pd.DataFrame(columns=COLUMNS, dtype='float64')
    ann = ann.sort_index()
    trend = trend.sort_index() if trend is not None and not trend.empty else pd.DataFrame()
    rows = []
    for when, a in ann.iterrows():
        est, actual = a.get('eps_estimate', np.nan), a.get('eps_actual', np.nan)
        month_before = next_q = np.nan
        if not trend.empty:
            pre = _about(trend[(trend.index < when) & (trend.index >= when - PRE_WINDOW)], when)
            if not pre.empty:
                last = pre.iloc[-1]
                next_q = last.get('eps_1q', np.nan)
                if pd.isna(est):
                    est = last.get('eps_0q', np.nan)
                month_before = last.get('eps_0q_30d', np.nan)
            near = _about(trend[(trend.index >= when - MONTH - MONTH_SLACK) & (trend.index <= when - MONTH + MONTH_SLACK)], when)
            if not near.empty and 'eps_0q' in near:
                pick = (near.index - (when - MONTH)).to_series().abs().argmin()
                v = near['eps_0q'].iloc[pick]
                if pd.notna(v):
                    month_before = v                     # a snapshot really taken a month before beats the 30d column
        surprise = actual - est if pd.notna(actual) and pd.notna(est) else np.nan
        rows.append({'estimate_at_announcement': est, 'estimate_1m_before': month_before, 'actual': actual,
                     'next_q_estimate': next_q, 'surprise': surprise,
                     'surprise_pct': surprise / abs(est) * 100 if pd.notna(surprise) and est else np.nan,
                     'revision_1m': est - month_before if pd.notna(est) and pd.notna(month_before) else np.nan})
    out = pd.DataFrame(rows, index=pd.DatetimeIndex(ann.index, name='announced'), columns=COLUMNS).astype('float64')
    return out[out[['estimate_at_announcement', 'actual']].notna().any(axis=1)]
