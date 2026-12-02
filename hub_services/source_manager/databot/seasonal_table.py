"""Seasonal table (pure, tested): what the site's Macro Cycle tab shows for one instrument, recorded by the Data Hub
bot once a day (key seasonaltable, at 00:00 Rome), one row a day, so the history of what the table said is kept.

row(closes, today) -> {field: value}, or None when there is too little history:

  years            completed years in the stats (January's count)
  mNN_up .. mNN_n  for each calendar month 01-12, over every completed year: the share of up years, the average,
                   standard deviation, lowest and highest monthly return, and the number of years (fractions)
  tyNN             this year's return in month NN so far (the month still running, to its latest close); absent for
                   months not reached
  partial          the month still running (1-12), or 0 once the latest close is in an earlier month than `today`
  ytd, avg_ytd     this year's return so far, and the months' average returns compounded to the latest month
  last_close       when the latest close was (epoch seconds)

closes are [[ms, close], ...] in time order; months are taken in UTC, as the bars are stamped. The midend
(arcium_midend api/seasonals.py) assembles these rows into the Cycle tab's table and charts.
"""
from __future__ import annotations

import math
from datetime import date, datetime, timezone

MIN_POINTS = 300          # about a year and a quarter of daily closes
STATS = ('up', 'mean', 'std', 'min', 'max', 'n')


def _ym(ms: float) -> tuple[int, int]:
    d = datetime.fromtimestamp(ms / 1000, tz=timezone.utc)
    return d.year, d.month - 1                        # month 0-11


def month_stats(closes: list) -> tuple[list[dict], int, dict] | None:
    """(12 month stats, the latest close's year, month ends), or None (each month needs two completed years)."""
    if len(closes) < MIN_POINTS:
        return None
    year = _ym(closes[-1][0])[0]
    ends: dict[tuple[int, int], list] = {}            # (year, month) -> that month's last close, in time order
    for p in closes:
        ends[_ym(p[0])] = p
    keys = list(ends)
    by: list[list[float]] = [[] for _ in range(12)]
    for i in range(1, len(keys)):
        y, mo = keys[i]
        if y >= year:                                 # completed years only
            continue
        by[mo].append(ends[keys[i]][1] / ends[keys[i - 1]][1] - 1)
    if any(len(r) < 2 for r in by):
        return None
    stats = []
    for r in by:
        mean = sum(r) / len(r)
        std = math.sqrt(sum((x - mean) ** 2 for x in r) / (len(r) - 1))
        stats.append({'up': sum(1 for x in r if x > 0) / len(r), 'mean': mean, 'std': std,
                      'min': min(r), 'max': max(r), 'n': float(len(r))})
    return stats, year, ends


def row(closes: list, today: date) -> dict[str, float] | None:
    ms = month_stats(closes)
    if ms is None:
        return None
    stats, year, ends = ms
    out: dict[str, float] = {'years': stats[0]['n']}
    for mo, s in enumerate(stats):
        for k in STATS:
            out[f'm{mo + 1:02d}_{k}'] = s[k]
    done = []
    for mo in range(12):
        end = ends.get((year, mo))
        prev = ends.get((year - 1, 11) if mo == 0 else (year, mo - 1))
        if end and prev:
            r = end[1] / prev[1] - 1
            out[f'ty{mo + 1:02d}'] = r
            done.append(r)
    last_month = _ym(closes[-1][0])[1]
    out['partial'] = float(last_month + 1 if (last_month == today.month - 1 and year == today.year) else 0)
    if done:
        out['ytd'] = math.prod(1 + r for r in done) - 1
    out['avg_ytd'] = math.prod(1 + s['mean'] for s in stats[:last_month + 1]) - 1
    out['last_close'] = closes[-1][0] / 1000
    return out


def splice_history(recent: list, older: list) -> list:
    """The recent source's closes with the older source's earlier closes in front, scaled to meet the recent ones at
    the first day both hold (returns kept; adjusted and unadjusted bars join without a step). The same rule as the
    midend's price reads (arcium_midend api/store.py), so the table and the site's charts use the same closes."""
    if not recent or not older or older[0][0] >= recent[0][0]:
        return recent
    day = 86_400_000
    first = recent[0][0]
    near = [p for p in older if abs(p[0] - first) < day]
    if not near or not near[0][1]:
        return recent
    k = recent[0][1] / near[0][1]
    return [[t, v * k] for t, v in older if t < first - day // 2] + recent
