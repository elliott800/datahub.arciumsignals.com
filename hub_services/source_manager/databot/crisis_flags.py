"""Global crisis flags (pure, tested): the Macro_Workbook Flags sheet's rules, evaluated day by day from what the
warehouse records, so the history of every economy's flags is kept point-in-time.

Ported from FUll_SCAN engine/stats/macro_flags.py with its config [macro.flags] (CFG below, the same thresholds).

Checks: each check's value is ranked against its own full history up to that day (point-in-time, at least 30
observations): above the 70th percentile or below the 30th flags, bullish or bearish by the check's direction
(DIRECTION: +1 high is bullish, -1 high is bearish). Two classic recession signals flag bearish on their own as well:
an inverted yield curve (any spread below 0) and the Sahm rule (0.50 or more). Two checks use classic bands instead of percentiles:
capacity utilization above 90% bearish (overheating), 75 to 90% bullish, below 75% bearish; put/call (contrarian)
above 1.20 bullish, below 0.66 bearish.
  yield_curve   lowest government spread (long minus short)                         +1
  gdp_growth    latest GDP growth (annualized q/q %)                                +1
  gdp_estimate  GDP estimate (GDPNow, or the OECD projection) minus the latest actual +1
  capacity      capacity utilization %: above 90 bearish, 75-90 bullish, below 75 bearish (no percentile)
  unemployment  unemployment %                                                       -1
  sahm          Sahm rule                                                            -1
  cpi, ppi      y/y %                                                                -1
  index_rise    main index fund: largest rise in the last 21 trading days (low to a later high)  +1
  index_drop    main index fund: largest fall in the last 21 trading days (high to a later low)  +1 (a smaller fall ranks higher)
  transport     US transport fund (IYT): larger 21-day move: +5% or more bullish, -5% or worse bearish (no percentile)
  vol_level     volatility index level (the value shown is its percentile)           -1
  vol_change    volatility index: larger 21-day move                                 -1
  put_call      the latest daily put/call (Cboe equity for the US): above 1.20 bullish, below 0.66 bearish (no percentile)
  export_move   main export price vs 21 trading days ago                             +1 exporters, -1 oil importers
Notes (crisis news): sovereign rating (S&P, Moody's, Fitch average; a downgrade in the last 30 days or a negative
outlook bearish, an upgrade bullish), earthquakes / tsunamis (GDACS Orange or Red in 30 days bearish), WHO outbreak
notices (30 days, noted), war coverage (GDELT escalation or sustained coverage bearish), crisis headlines (Google
News: the last 24 hours; a surge of 5 or more, at least 3x the 30-day daily average, bearish).
Monitor-only economies ("watch": true, too little published data for the checks): only the yield curve and the crisis
notes are kept; status is Crisis warning when a crisis note flags, else Monitoring.
Counts are weighted (GDP growth and the GDP estimate count double). Status: Crisis warning when bearish flags are over
75% of the flags or any crisis note flags while active (an article of its kind in the last 48 hours); else Bullish / Neutral / Watch on Net = (bullish - bearish) / flags
against +-20%. A figure older than its staleness limit raises nothing (n/a).
"""
from __future__ import annotations

import math

import numpy as np
import pandas as pd

BEAR, BULL, OK = -1.0, 1.0, 0.0
CFG = dict(pct_high=0.70, pct_low=0.30, pct_min_obs=30, yield_curve_below=0.0, sahm_at_or_above=0.5,
           putcall_bullish_above=1.20, putcall_bearish_below=0.66, transport_move=0.05, capacity_low=75.0, capacity_high=90.0,
           window=21, putcall_days=1,   # put/call: the latest daily ratio (what its chart ends on)
           conflict_spike_ratio=3.0, conflict_min_share=0.3, conflict_sustained_share=0.5,
           disaster_levels=(2, 3), notes_days=30, active_hours=48, news_min=5, news_spike=3.0, news_base_days=7, crisis_bear_pct=0.75, neutral_band=0.20,
           weights={'gdp_growth': 2, 'gdp_estimate': 2})
# key, sheet column, unit (pp = points as published, pct = fraction, x = ratio, pctile = 0..1)
CHECKS = [('yield_curve', 'Curve', 'pp'), ('gdp_growth', 'GDP', 'pp'), ('gdp_estimate', 'Estimate', 'pp'),
          ('capacity', 'Capacity', 'pp'), ('unemployment', 'Unemployment', 'pp'), ('sahm', 'Sahm', 'pp'),
          ('cpi', 'CPI', 'pp'), ('ppi', 'PPI', 'pp'), ('index_rise', 'Rise', 'pct'), ('index_drop', 'Drop', 'pct'),
          ('transport', 'Transport', 'pct'), ('vol_level', 'Volatility', 'pctile'), ('vol_change', 'Vol move', 'pct'),
          ('put_call', 'Put/call', 'x'), ('export_move', 'Export', 'pct')]
# +1: a high value (above the 70th percentile of its history) is bullish, a low one bearish; -1 the reverse
DIRECTION = {'yield_curve': 1, 'gdp_growth': 1, 'gdp_estimate': 1, 'capacity': 1, 'unemployment': -1, 'sahm': -1,
             'cpi': -1, 'ppi': -1, 'index_rise': 1, 'index_drop': 1, 'transport': 1, 'vol_level': -1,
             'vol_change': -1, 'put_call': 1, 'export_move': 1}
NOTES = [('rating', 'Rating'), ('rating_prev', 'Previous'), ('quake', 'Quake'), ('outbreak', 'Outbreak'),
         ('conflict', 'War'), ('news', 'News')]
STATUS = {1.0: 'Bullish', 0.0: 'Neutral', -1.0: 'Watch', -2.0: 'Crisis warning', 2.0: 'Monitoring'}
WATCH_CHECKS = ('yield_curve',)            # the only check a monitor-only economy keeps
STALE_MACRO = pd.Timedelta(days=365)       # a monthly / quarterly figure older than this is not current
STALE_DAILY = pd.Timedelta(days=10)        # a daily market series that stopped this long ago is not current
LETTERS = ['AAA', 'AA+', 'AA', 'AA-', 'A+', 'A', 'A-', 'BBB+', 'BBB', 'BBB-', 'BB+', 'BB', 'BB-', 'B+', 'B', 'B-',
           'CCC+', 'CCC', 'CCC-', 'CC', 'C', 'D']     # sheet scale: 1 = AAA ... 22 = D


# ── series helpers (pd.Series indexed by when each value became public) ─────────────────────────────────────────────

def _s(x) -> pd.Series:
    return pd.Series(x, dtype='float64').dropna() if x is not None else pd.Series(dtype='float64')


def window_moves(px, days) -> dict[str, pd.Series]:
    """For every close with `days` earlier closes: over that window (days + 1 closes) the largest rise (a low to a
    later high), the largest fall (a high to a later low, <= 0) and the larger move of the latest close (the rise
    from the window's low or the fall from its high, signed)."""
    s = _s(px)
    if len(s) < days + 1:
        e = pd.Series(dtype='float64')
        return {'rise': e, 'fall': e, 'larger': e}
    w = np.lib.stride_tricks.sliding_window_view(s.to_numpy(), days + 1)
    idx = s.index[days:]
    rise = (w / np.minimum.accumulate(w, axis=1)).max(axis=1) - 1
    fall = (w / np.maximum.accumulate(w, axis=1)).min(axis=1) - 1
    up, down = w[:, -1] / w.min(axis=1) - 1, w[:, -1] / w.max(axis=1) - 1
    larger = np.where(up >= -down, up, down)
    return {k: pd.Series(v, index=idx, dtype='float64') for k, v in (('rise', rise), ('fall', fall), ('larger', larger))}


def largest_rise(px, days):
    r = window_moves(px, days)['rise']
    return float(r.iloc[-1]) if len(r) else None


def largest_fall(px, days):
    r = window_moves(px, days)['fall']
    return float(r.iloc[-1]) if len(r) else None


def rank(history: pd.Series, value, min_obs: int = 30):
    """value's percentile within `history` (mid-rank: ties count half), or None with too little history."""
    h = _s(history)
    if value is None or len(h) < min_obs:
        return None
    a = h.to_numpy()
    return float(((a < value).sum() + 0.5 * (a == value).sum()) / len(a))


def larger_move(px, days):
    s = _s(px)
    if len(s) < 2:
        return None
    w = s.iloc[-(days + 1):]
    up, down = float(s.iloc[-1] / w.min() - 1), float(s.iloc[-1] / w.max() - 1)
    return up if up >= -down else down


def rise_from_low(px, days):
    s = _s(px)
    return float(s.iloc[-1] / s.iloc[-days:].min() - 1) if len(s) >= 2 else None


def percentile_of_last(x):
    s = _s(x)
    if len(s) < 30:
        return None
    cur = s.iloc[-1]
    return float(((s < cur).sum() + 0.5 * (s == cur).sum()) / len(s))


def change_over(x, days):
    s = _s(x)
    return float(s.iloc[-1] / s.iloc[-1 - days] - 1) if len(s) > days else None


def sahm_from(unemployment) -> pd.Series:
    """Sahm rule from monthly unemployment: the 3-month average minus its low of the prior 12 months."""
    u = _s(unemployment)
    if len(u) < 15:
        return pd.Series(dtype='float64')
    m3 = u.rolling(3).mean()
    return (m3 - m3.shift(1).rolling(12).min()).dropna()


def yoy(x) -> pd.Series:
    """% change against the latest value at least ~11 months earlier (by availability)."""
    s = _s(x)
    if s.empty:
        return s
    prior = s.reindex(s.index - pd.Timedelta(days=345), method='ffill') if s.index.is_monotonic_increasing else None
    if prior is None:
        return pd.Series(dtype='float64')
    prior.index = s.index
    return ((s / prior - 1) * 100).replace([np.inf, -np.inf], np.nan).dropna()


def annualize(x, from_level=False) -> pd.Series:
    """q/q % (or a quarterly level) -> annualized q/q %."""
    s = _s(x)
    if from_level:
        return (((s / s.shift(1)) ** 4 - 1) * 100).dropna()
    return (((1 + s / 100) ** 4 - 1) * 100).dropna()


def difference(a, b) -> pd.Series:
    """a - b, b as of each date of a (within 120 days)."""
    a, b = _s(a), _s(b)
    if a.empty or b.empty:
        return pd.Series(dtype='float64')
    m = pd.merge_asof(a.rename('a').to_frame(), b.rename('b').to_frame(), left_index=True, right_index=True,
                      tolerance=pd.Timedelta(days=120))
    return (m['a'] - m['b']).dropna()


def current(s: pd.Series, asof: pd.Timestamp, stale: pd.Timedelta):
    """The last value public at `asof`, or None when there is none or it is stale."""
    if s is None or s.empty:
        return None
    i = s.index.searchsorted(asof, side='right')
    if i == 0 or asof - s.index[i - 1] > stale:
        return None
    return float(s.iloc[i - 1])


def upto(s: pd.Series, asof: pd.Timestamp) -> pd.Series:
    if s is None or s.empty:
        return pd.Series(dtype='float64')
    return s.iloc[:s.index.searchsorted(asof, side='right')]


def fresh(s: pd.Series, asof: pd.Timestamp, stale=STALE_DAILY) -> pd.Series:
    """The history up to asof, or empty when its last point is stale."""
    h = upto(s, asof)
    return h if len(h) and asof - h.index[-1] <= stale else pd.Series(dtype='float64')


# ── notes ────────────────────────────────────────────────────────────────────────────────────────────────────────────

def letter(sheet_score: float) -> str:
    return LETTERS[min(len(LETTERS) - 1, max(0, int(round(sheet_score)) - 1))]


def rating_state(agencies: dict, asof: pd.Timestamp, days=30) -> dict:
    """agencies: {agency: DataFrame [value (21 = AAA ... 0 = default), outlook] indexed by availability}.
    Returns text, prev text and signal: a downgrade in the last `days` (or a negative outlook) bearish, an upgrade
    bullish. The average is shown on the sheet's scale (1 = AAA ... 22 = D)."""
    now, before, last_change, outlooks = [], [], None, []
    for df in (agencies or {}).values():
        h = df[df.index <= asof].dropna(subset=['value']) if df is not None and len(df) else None
        if h is None or h.empty:
            continue
        now.append(float(h['value'].iloc[-1]))
        if 'outlook' in h and pd.notna(h['outlook'].iloc[-1]):
            outlooks.append(float(h['outlook'].iloc[-1]))
        ch = h['value'].ne(h['value'].shift()).iloc[1:]
        changed = h.index[1:][ch.to_numpy()]
        if len(changed):
            t = changed[-1]
            if last_change is None or t > last_change[0]:
                last_change = (t, float(h['value'].iloc[-1]) - float(h['value'][h.index < t].iloc[-1]))
        before.append(float(h['value'][h.index <= asof - pd.Timedelta(days=days)].iloc[-1])
                      if (h.index <= asof - pd.Timedelta(days=days)).any() else float(h['value'].iloc[-1]))
    if not now:
        return {'text': 'n/a (not rated)', 'prev': '', 'signal': OK, 'flag': False}
    avg, prev = 22 - sum(now) / len(now), 22 - sum(before) / len(before)
    down, up = avg > prev + 1e-9, avg < prev - 1e-9
    watch = any(o < 0 for o in outlooks)
    tag = '▼ DOWNGRADE · ' if down else '▲ UPGRADE · ' if up else '▼ NEGATIVE OUTLOOK · ' if watch else ''
    text = f'{tag}{avg:.1f} {letter(avg)}'
    if last_change:
        text += f' · last change {last_change[0].date()}'
        p = 22 - (sum(now) - last_change[1]) / len(now)
        prev_text = f'{p:.1f} {letter(p)} · until {last_change[0].date()}'
    else:
        prev_text = f'{avg:.1f} {letter(avg)} · no change recorded'
    sig = BEAR if (down or watch) else BULL if up else OK
    return {'text': text, 'prev': prev_text, 'signal': sig, 'flag': sig != OK}


def quake_note(events: pd.DataFrame | None, iso3: str, asof: pd.Timestamp, cfg=CFG) -> dict:
    if events is None or events.empty or not iso3:
        return {'text': '', 'signal': OK}
    w = events[(events.index <= asof) & (events.index > asof - pd.Timedelta(days=cfg['notes_days']))]
    w = w[w['iso3'].astype(str).str.upper() == iso3.upper()]
    if w.empty:
        return {'text': '', 'signal': OK}
    text = '; '.join(f"{t.date()} {r['name']} ({r.get('severity') or ''}, {r.get('alert') or ''} alert)"
                     for t, r in w.iterrows())
    return {'text': text, 'signal': BEAR if w['level'].astype(float).isin(cfg['disaster_levels']).any() else OK}


def outbreak_note(notices: pd.DataFrame | None, names: list[str], asof: pd.Timestamp, cfg=CFG) -> dict:
    if notices is None or notices.empty or not names:
        return {'text': '', 'signal': OK}
    w = notices[(notices.index <= asof) & (notices.index > asof - pd.Timedelta(days=cfg['notes_days']))]
    hit = w[w['title'].astype(str).str.lower().apply(lambda t: any(n.lower() in t for n in names))]
    # outbreaks are noted (red text on the sheet) and flag: a WHO notice is crisis news
    return {'text': '; '.join(f"{t.date()} WHO: {r['title']}" for t, r in hit.iterrows()),
            'signal': BEAR if len(hit) else OK}


def conflict_note(coverage: pd.Series | None, asof: pd.Timestamp, cfg=CFG) -> dict:
    v = upto(_s(coverage), asof)
    if len(v) < 40 or asof - v.index[-1] > pd.Timedelta(days=7):
        return {'text': '', 'signal': OK}
    base = float(v.iloc[-93:-3].median())
    peak, m30 = float(v.iloc[-3:].max()), float(v.iloc[-30:].mean())
    ratio = peak / base if base > 0 else None
    if ratio and ratio >= cfg['conflict_spike_ratio'] and peak >= cfg['conflict_min_share']:
        return {'text': f'ESCALATION: war coverage {ratio:.1f}x its 90-day median ({peak:.2f}% of world news)',
                'signal': BEAR}
    if m30 >= cfg['conflict_sustained_share']:
        return {'text': f'SUSTAINED: war coverage averages {m30:.2f}% of world news over 30 days', 'signal': BEAR}
    return {'text': f'war coverage {m30:.2f}% of world news (30-day avg)', 'signal': OK}


def news_note(heads: pd.DataFrame | None, asof: pd.Timestamp, cfg=CFG) -> dict:
    """Crisis headlines of the last 24 hours: the count by kind and the latest; a surge flags."""
    if heads is None or heads.empty or 'title' not in heads:
        return {'text': '', 'signal': OK}
    h = heads[heads.index <= asof]
    day = h[h.index > asof - pd.Timedelta(days=1)]
    if day.empty:
        return {'text': '', 'signal': OK}
    kinds = day['kind'].astype(str).value_counts()
    last = day.iloc[-1]
    src = f" ({last['source']})" if last.get('source') else ''
    text = f"{len(day)} in 24h ({', '.join(f'{k} {n}' for k, n in kinds.items())}) · {last['title']}{src}"
    prior = h[(h.index <= asof - pd.Timedelta(days=1)) & (h.index > asof - pd.Timedelta(days=31))]
    span = (asof - pd.Timedelta(days=1) - h.index[0]).total_seconds() / 86400 if len(h) else 0
    base = len(prior) / max(1.0, min(30.0, span))
    surge = span >= cfg['news_base_days'] and len(day) >= cfg['news_min'] and len(day) >= cfg['news_spike'] * max(base, 1.0)
    return {'text': ('SURGE: ' if surge else '') + text, 'signal': BEAR if surge else OK}


# ── evaluation ───────────────────────────────────────────────────────────────────────────────────────────────────────

def _sig(v, bear=False, bull=False):
    if v is None:
        return math.nan
    return BEAR if bear else BULL if bull else OK


def evaluate(inp: dict, notes: dict | None = None, cfg=CFG, watch: bool = False, pct: dict | None = None) -> dict:
    """inp: {spreads: {label: value}, <check>: value ..., export_side}, each None when missing or stale.
    pct: {check: percentile of today's value within its own history (0..1), None with too little history}.
    notes: {key: {text, signal}}. Returns {values, signals, pctiles, bear, bull, net, status}."""
    f, val, sig, pct = cfg, {}, {}, dict(pct or {})
    spreads = {k: v for k, v in (inp.get('spreads') or {}).items() if v is not None}
    val['yield_curve'] = min(spreads.values()) if spreads else None
    for k, _, _ in CHECKS:
        if k != 'yield_curve':
            val[k] = inp.get(k)
    side = -1 if inp.get('export_side') == 'importer' else 1
    for k, _, _ in CHECKS:
        x, q = val[k], pct.get(k)
        d = DIRECTION[k] * (side if k == 'export_move' else 1)
        hi, lo = q is not None and q > f['pct_high'], q is not None and q < f['pct_low']
        if k == 'capacity':                        # classic bands, not percentiles
            sig[k] = _sig(x, bear=x is not None and (x > f['capacity_high'] or x < f['capacity_low']),
                          bull=x is not None and f['capacity_low'] <= x <= f['capacity_high'])
            continue
        if k == 'transport':                       # classic: the larger 21-day move, -5% or worse bearish, +5% bullish
            sig[k] = _sig(x, bull=x is not None and x >= f['transport_move'], bear=x is not None and x <= -f['transport_move'])
            continue
        if k == 'put_call':                        # classic bands (contrarian), not percentiles
            sig[k] = _sig(x, bull=x is not None and x > f['putcall_bullish_above'],
                          bear=x is not None and x < f['putcall_bearish_below'])
            continue
        classic = (k == 'yield_curve' and x is not None and x < f['yield_curve_below']) or \
                  (k == 'sahm' and x is not None and x >= f['sahm_at_or_above'])
        sig[k] = _sig(x, bear=classic or (hi and d < 0) or (lo and d > 0), bull=(hi and d > 0) or (lo and d < 0))
    notes = notes or {}
    w = f.get('weights', {})
    # an inactive crisis note (no article of its kind in 48 hours) counts for nothing; the sovereign rating still counts
    # as a factor, it only cannot raise Crisis warning without a financial article
    items = list(sig.items()) + [(k, n.get('signal', OK)) for k, n in notes.items() if n.get('active', True) or k == 'rating']
    bear = float(sum(w.get(k, 1) for k, s in items if s == BEAR))
    bull = float(sum(w.get(k, 1) for k, s in items if s == BULL))
    total = bull + bear
    net = (bull - bear) / total if total else math.nan
    # a crisis note raises Crisis warning only while it is active: a matching article in the last 48 hours
    news = any(n.get('signal') == BEAR and n.get('active', True) for n in notes.values())
    if watch:
        status = -2.0 if news else 2.0
    elif news or (total and bear / total > f['crisis_bear_pct']):
        status = -2.0
    elif not total or abs(net) <= f['neutral_band']:
        status = 0.0
    else:
        status = 1.0 if net > 0 else -1.0
    return {'values': val, 'signals': sig, 'pctiles': pct, 'bear': bear, 'bull': bull, 'net': net, 'status': status}


# each crisis note and the kind of article that makes it active (the crisis news columns: Disaster, War, Pandemic,
# Financial); the headline surge note is articles itself
CRISIS_KIND = {'quake': 'disaster', 'conflict': 'war', 'outbreak': 'pandemic', 'rating': 'financial'}


def has_article(heads: pd.DataFrame | None, notices: pd.DataFrame | None, econ: dict, kind: str, asof: pd.Timestamp,
                cfg=CFG) -> bool:
    """Whether the economy has an article of this kind in the last `active_hours` (48): its crisis headlines, and for
    pandemic a WHO outbreak notice naming it (pure)."""
    lo = asof - pd.Timedelta(hours=cfg['active_hours'])
    if heads is not None and not heads.empty and 'kind' in heads:
        h = heads[(heads.index > lo) & (heads.index <= asof)]
        if (h['kind'].astype(str) == kind).any():
            return True
    if kind == 'pandemic' and notices is not None and not notices.empty and 'title' in notices:
        names = [n.lower() for n in (econ.get('who_names') or [econ.get('name', '')]) if n]
        w = notices[(notices.index > lo) & (notices.index <= asof)]
        return bool(w['title'].astype(str).str.lower().apply(lambda t: any(n in t for n in names)).any())
    return False


def flags_on(econ: dict, data: dict, asof: pd.Timestamp, cfg=CFG) -> tuple[dict, dict]:
    """One day's row for an economy. data: {'series': {name: pd.Series (prepared)}, 'ratings': {...},
    'disasters': frame, 'outbreaks': frame, 'conflict': series}. Returns (row of numbers, row of note texts)."""
    S = data.get('series', {})
    M = data.get('_metrics')
    if M is None:                                  # each check's history, built once per economy
        M = data['_metrics'] = metrics(econ, S, cfg)
    inp, pct = {'export_side': (econ.get('export') or {}).get('side', '')}, {}
    inp['spreads'] = {k: current(S.get(f'spread:{k}'), asof, STALE_MACRO) for k in (econ.get('spreads') or {})}
    for k, (hist, stale) in M.items():
        x = current(hist, asof, stale)
        if k == 'yield_curve':                     # today's value: the lowest current spread
            x = min((v for v in inp['spreads'].values() if v is not None), default=None)
        q = rank(upto(hist, asof), x, cfg['pct_min_obs']) if x is not None else None
        if k == 'vol_level':                       # shown as its percentile
            x = q
        if k != 'yield_curve':
            inp[k] = x
        pct[k] = q
    watch = bool(econ.get('watch'))
    if watch:                          # monitor-only: the curve and the crisis notes
        inp, pct = {'spreads': inp['spreads']}, {'yield_curve': pct.get('yield_curve')}
    rating = rating_state(data.get('ratings') or {}, asof) if econ.get('rating') else {'text': '', 'prev': '', 'signal': OK}
    notes = {'rating': {'text': rating['text'], 'signal': rating['signal']},
             'rating_prev': {'text': rating['prev'], 'signal': OK},
             'quake': quake_note(data.get('disasters'), econ.get('iso3', ''), asof, cfg),
             'outbreak': outbreak_note(data.get('outbreaks'), econ.get('who_names') or ([econ['name']] if econ.get('iso3') else []), asof, cfg),
             'conflict': conflict_note(data.get('conflict'), asof, cfg),
             'news': news_note(data.get('news'), asof, cfg)}
    for k, kind in CRISIS_KIND.items():
        notes[k]['active'] = has_article(data.get('news'), data.get('outbreaks'), econ, kind, asof, cfg)
    ev = evaluate(inp, notes, cfg, watch, pct)
    row = {}
    for k, _, _ in CHECKS:
        v = ev['values'].get(k)
        row[k] = math.nan if v is None else float(v)
        row[f'{k}_sig'] = ev['signals'].get(k, math.nan)
        q = ev['pctiles'].get(k)
        row[f'{k}_pct'] = math.nan if q is None else float(q)
    for k, n in notes.items():
        row[f'{k}_sig'] = float(n['signal'])
    row.update(bear=ev['bear'], bull=ev['bull'], net=ev['net'], status=ev['status'])
    return row, {k: n['text'] for k, n in notes.items()}


def metrics(econ: dict, S: dict, cfg=CFG) -> dict[str, tuple[pd.Series, pd.Timedelta]]:
    """Each check's full history (the value it would have shown on each day) and its staleness limit (pure)."""
    wd, out = cfg['window'], {}
    spreads = [_s(S.get(f'spread:{k}')) for k in (econ.get('spreads') or {})]
    spreads = [s for s in spreads if len(s)]
    if spreads:
        out['yield_curve'] = (pd.concat(spreads, axis=1).sort_index().ffill().min(axis=1).dropna(), STALE_MACRO)
    cap = _s(S.get('capacity'))
    if len(cap) and 50 <= cap.mean() <= 100:      # a utilization rate (not a survey balance or index)
        out['capacity'] = (cap, STALE_MACRO)
    for k in ('cpi', 'ppi', 'sahm', 'unemployment'):
        if len(_s(S.get(k))):
            out[k] = (_s(S.get(k)), STALE_MACRO)
    if len(_s(S.get('gdp'))):
        out['gdp_growth'] = (_s(S.get('gdp')), STALE_MACRO)
    ch = difference(S.get('gdp_estimate'), S.get('gdp'))
    if len(ch):
        out['gdp_estimate'] = (ch, STALE_MACRO)
    mv = window_moves(S.get('index'), wd)
    if len(mv['rise']):
        out['index_rise'], out['index_drop'] = (mv['rise'], STALE_DAILY), (mv['fall'], STALE_DAILY)
    tr = window_moves(S.get('transport'), wd)['larger']
    if len(tr):
        out['transport'] = (tr, STALE_DAILY)
    vol = _s(S.get('vol'))
    if len(vol):
        out['vol_level'] = (vol, STALE_DAILY)
        vm = window_moves(vol, wd)['larger']
        if len(vm):
            out['vol_change'] = (vm, STALE_DAILY)
    pc = _s(S.get('put_call'))
    if len(pc):
        out['put_call'] = (pc.rolling(cfg['putcall_days'], min_periods=1).mean(), STALE_DAILY)
    ex = _s(S.get('export'))
    if len(ex) > wd:
        out['export_move'] = ((ex / ex.shift(wd) - 1).dropna(), STALE_DAILY)
    return out


def history(econ: dict, data: dict, days: pd.DatetimeIndex, cfg=CFG) -> dict[str, pd.DataFrame]:
    """frames {'flags': numbers, 'notes': texts} with one row per day in `days` (each stamped at that time)."""
    rows, texts = [], []
    for d in days:
        r, t = flags_on(econ, data, d, cfg)
        rows.append(r)
        texts.append(t)
    idx = pd.DatetimeIndex(days, name='available')
    flags = pd.DataFrame(rows, index=idx).astype('float64')
    notes = pd.DataFrame(texts, index=idx, columns=[k for k, _ in NOTES]).fillna('')
    return {'flags': flags, 'notes': notes}


def prepare(econ: dict, raw: dict) -> dict:
    """raw: {part: pd.Series as recorded} -> the named, transformed series flags_on reads (pure).
    A part is 'fred:ID[@yoy|ann|qoq_ann]', 'A - B', or any other recorded part."""
    def one(part: str) -> pd.Series:
        if not part:
            return pd.Series(dtype='float64')
        if ' - ' in part:
            a, b = part.split(' - ', 1)
            return difference(one(a.strip()), one(b.strip()))
        base, _, how = part.partition('@')
        s = _s(raw.get(base))
        if how == 'yoy':
            return yoy(s)
        if how == 'ann':
            return annualize(s)
        if how == 'qoq_ann':
            return annualize(s, from_level=True)
        return s
    ser = econ.get('series') or {}
    out = {k: one(p) for k, p in ser.items() if p and p != 'computed'}
    if ser.get('sahm') == 'computed':
        out['sahm'] = sahm_from(out.get('unemployment'))
    for label, p in (econ.get('spreads') or {}).items():
        out[f'spread:{label}'] = one(p)
    if econ.get('index') or econ.get('etf'):      # the headline index, else the country fund
        out['index'] = one(f"price:{econ.get('index') or econ['etf']}")
    for k in ('vol', 'export'):
        if econ.get(k):
            out[k] = one(econ[k]['series'])
    if econ.get('put_call'):
        out['put_call'] = one(econ['put_call'])
    if econ.get('transport'):
        out['transport'] = one(econ['transport'])
    return out


def parts_of(econ: dict) -> list[str]:
    """Every recorded part an economy's flags read (before transforms)."""
    ps = []
    for p in list((econ.get('series') or {}).values()) + list((econ.get('spreads') or {}).values()) + \
            [econ.get('put_call'), econ.get('transport')] + [(econ.get(k) or {}).get('series') for k in ('vol', 'export')] + \
            ([f"price:{econ.get('index') or econ['etf']}"] if econ.get('index') or econ.get('etf') else []):
        if not p or p == 'computed':
            continue
        for q in p.split(' - '):
            ps.append(q.strip().partition('@')[0])
    return sorted(set(ps))
