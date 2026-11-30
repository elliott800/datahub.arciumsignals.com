"""Global crisis flags (pure, tested): the Macro_Workbook Flags sheet's rules, evaluated day by day from what the
warehouse records, so the history of every economy's flags is kept point-in-time.

Ported from FUll_SCAN engine/stats/macro_flags.py with its config [macro.flags] (CFG below, the same thresholds).

Checks (value, then bearish / bullish):
  yield_curve   lowest government spread: any below 0 bearish; all above 0 bullish
  capacity      capacity utilization %: below 70 bearish; above 90 with CPI or PPI above 2.5 = overheating (bearish)
  index_drop    main index fund: worst one-day return of the last 21 trading days; -5% or worse bearish
  sahm          Sahm rule: 0.5 or more bearish
  put_call      3-day average put/call: 0.6 to 1.2 bearish; 1.2 or more bullish (contrarian)
  gdp_estimate  GDP estimate (GDPNow, or the OECD projection) minus the latest actual: 1 point or more below bearish
  transport     US transport fund (IYT): larger 21-day move; +5% bullish, -5% bearish
  gdp_growth    latest GDP growth (annualized q/q %): above 2.5 bullish
  unemployment  below 5% bullish
  index_rise    main index fund vs its lowest close of the window: 5% or more above bullish
  vol_level     volatility index: percentile of its history; above the 68th bearish, below the 32nd bullish,
                beyond the 95th / 5th neutral (extremes tend to reverse)
  vol_change    volatility index: larger 21-day move; +5% bearish, -5% bullish
  export_move   exporters: main export price vs 21 trading days ago, 10%+ up bullish / down bearish;
                oil importers: the oil price, reversed
  cpi, ppi      y/y %: above 2.5 bullish (unless overheating); below 0 or 6 and above bearish
Notes (crisis news): sovereign rating (S&P, Moody's, Fitch average; a downgrade in the last 30 days or a negative
outlook bearish, an upgrade bullish), earthquakes / tsunamis (GDACS Orange or Red in 30 days bearish), WHO outbreak
notices (30 days, noted), war coverage (GDELT escalation or sustained coverage bearish), crisis headlines (Google
News: the last 24 hours; a surge of 5 or more, at least 3x the 30-day daily average, bearish).
Monitor-only economies ("watch": true, too little published data for the checks): only the yield curve and the crisis
notes are kept; status is Crisis warning when a crisis note flags, else Monitoring.
Counts are weighted (GDP growth and the GDP estimate count double). Status: Crisis warning when bearish flags are over
75% of the flags or any crisis news flags; else Bullish / Neutral / Watch on Net = (bullish - bearish) / flags
against +-20%. A figure older than its staleness limit raises nothing (n/a).
"""
from __future__ import annotations

import math

import numpy as np
import pandas as pd

BEAR, BULL, OK = -1.0, 1.0, 0.0
CFG = dict(yield_curve_below=0.0, capacity_below=70.0, capacity_overheat_above=90.0, overheat_inflation_above=2.5,
           inflation_bullish_above=2.5, inflation_bearish_below=0.0, inflation_bearish_at_or_above=6.0,
           index_drop=0.05, window=21, sahm_at_or_above=0.5, putcall_at_or_above=0.6, putcall_days=3,
           putcall_bullish_at_or_above=1.2, index_rise=0.05, vol_bear_pctile=0.68, vol_bull_pctile=0.32,
           vol_extreme_high=0.95, vol_extreme_low=0.05, vol_change=0.05, export_move=0.10,
           conflict_spike_ratio=3.0, conflict_min_share=0.3, conflict_sustained_share=0.5, gdp_drop_pp=1.0,
           transport_move=0.05, gdp_bullish_above=2.5, unemployment_bullish_below=5.0,
           disaster_levels=(2, 3), notes_days=30, news_min=5, news_spike=3.0, news_base_days=7, crisis_bear_pct=0.75, neutral_band=0.20,
           weights={'gdp_growth': 2, 'gdp_estimate': 2})
# key, sheet column, unit (pp = points as published, pct = fraction, x = ratio, pctile = 0..1)
CHECKS = [('yield_curve', 'Curve', 'pp'), ('capacity', 'Capacity', 'pp'), ('index_drop', 'Drop', 'pct'),
          ('sahm', 'Sahm', 'pp'), ('put_call', 'Put/call', 'x'), ('gdp_estimate', 'Estimate', 'pp'),
          ('transport', 'Transport', 'pct'), ('gdp_growth', 'GDP', 'pp'), ('unemployment', 'Unemployment', 'pp'),
          ('index_rise', 'Rise', 'pct'), ('vol_level', 'Volatility', 'pctile'), ('vol_change', 'Vol move', 'pct'),
          ('export_move', 'Export', 'pct'), ('cpi', 'CPI', 'pp'), ('ppi', 'PPI', 'pp')]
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


def worst_day(px, days):
    r = _s(px).pct_change().dropna()
    return float(r.iloc[-days:].min()) if len(r) else None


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


def evaluate(inp: dict, notes: dict | None = None, cfg=CFG, watch: bool = False) -> dict:
    """inp: {spreads: {label: value}, capacity, cpi, ppi, index_drop, sahm, put_call, gdp_change, transport,
    gdp_growth, unemployment, index_rise, vol_level, vol_change, export_move, export_side}, each None when missing
    or stale. notes: {key: {text, signal}}. Returns {values, signals, bear, bull, net, status}."""
    f, val, sig = cfg, {}, {}
    spreads = {k: v for k, v in (inp.get('spreads') or {}).items() if v is not None}
    if spreads:
        low = min(spreads, key=spreads.get)
        val['yield_curve'] = spreads[low]
        sig['yield_curve'] = _sig(spreads[low], bear=spreads[low] < f['yield_curve_below'],
                                  bull=all(x > 0 for x in spreads.values()))
    else:
        val['yield_curve'], sig['yield_curve'] = None, math.nan
    infl = [x for x in (inp.get('cpi'), inp.get('ppi')) if x is not None]
    cap = inp.get('capacity')
    overheat = cap is not None and cap > f['capacity_overheat_above'] and any(x > f['overheat_inflation_above'] for x in infl)
    val['capacity'], sig['capacity'] = cap, _sig(cap, bear=cap is not None and (cap < f['capacity_below'] or overheat))
    for k in ('cpi', 'ppi'):
        x = inp.get(k)
        val[k] = x
        sig[k] = _sig(x, bear=x is not None and (x < f['inflation_bearish_below'] or x >= f['inflation_bearish_at_or_above']),
                      bull=x is not None and f['inflation_bullish_above'] < x < f['inflation_bearish_at_or_above'] and not overheat)
    x = inp.get('index_drop')
    val['index_drop'], sig['index_drop'] = x, _sig(x, bear=x is not None and x <= -f['index_drop'])
    x = inp.get('sahm')
    val['sahm'], sig['sahm'] = x, _sig(x, bear=x is not None and x >= f['sahm_at_or_above'])
    x = inp.get('put_call')
    pc_bull = x is not None and x >= f['putcall_bullish_at_or_above']
    val['put_call'], sig['put_call'] = x, _sig(x, bear=x is not None and not pc_bull and x >= f['putcall_at_or_above'], bull=pc_bull)
    x = inp.get('gdp_change')
    val['gdp_estimate'], sig['gdp_estimate'] = x, _sig(x, bear=x is not None and x <= -f['gdp_drop_pp'])
    x = inp.get('transport')
    val['transport'], sig['transport'] = x, _sig(x, bull=x is not None and x >= f['transport_move'],
                                                 bear=x is not None and x <= -f['transport_move'])
    x = inp.get('gdp_growth')
    val['gdp_growth'], sig['gdp_growth'] = x, _sig(x, bull=x is not None and x > f['gdp_bullish_above'])
    x = inp.get('unemployment')
    val['unemployment'], sig['unemployment'] = x, _sig(x, bull=x is not None and x < f['unemployment_bullish_below'])
    x = inp.get('index_rise')
    val['index_rise'], sig['index_rise'] = x, _sig(x, bull=x is not None and x >= f['index_rise'])
    x = inp.get('vol_level')
    extreme = x is not None and (x > f['vol_extreme_high'] or x < f['vol_extreme_low'])
    val['vol_level'], sig['vol_level'] = x, _sig(x, bear=x is not None and not extreme and x > f['vol_bear_pctile'],
                                                 bull=x is not None and not extreme and x < f['vol_bull_pctile'])
    x = inp.get('vol_change')
    val['vol_change'], sig['vol_change'] = x, _sig(x, bear=x is not None and x >= f['vol_change'],
                                                   bull=x is not None and x <= -f['vol_change'])
    x = inp.get('export_move')
    side = -1 if inp.get('export_side') == 'importer' else 1
    big = x is not None and abs(x) >= f['export_move']
    val['export_move'], sig['export_move'] = x, _sig(x, bull=big and side * x > 0, bear=big and side * x < 0)
    notes = notes or {}
    w = f.get('weights', {})
    items = list(sig.items()) + [(k, n.get('signal', OK)) for k, n in notes.items()]
    bear = float(sum(w.get(k, 1) for k, s in items if s == BEAR))
    bull = float(sum(w.get(k, 1) for k, s in items if s == BULL))
    total = bull + bear
    net = (bull - bear) / total if total else math.nan
    news = any(n.get('signal') == BEAR for n in notes.values())
    if watch:
        status = -2.0 if news else 2.0
    elif news or (total and bear / total > f['crisis_bear_pct']):
        status = -2.0
    elif not total or abs(net) <= f['neutral_band']:
        status = 0.0
    else:
        status = 1.0 if net > 0 else -1.0
    return {'values': val, 'signals': sig, 'bear': bear, 'bull': bull, 'net': net, 'status': status}


def flags_on(econ: dict, data: dict, asof: pd.Timestamp, cfg=CFG) -> tuple[dict, dict]:
    """One day's row for an economy. data: {'series': {name: pd.Series (prepared)}, 'ratings': {...},
    'disasters': frame, 'outbreaks': frame, 'conflict': series}. Returns (row of numbers, row of note texts)."""
    S = data.get('series', {})
    wd = cfg['window']
    mac = lambda k: current(S.get(k), asof, STALE_MACRO)  # noqa: E731
    idx = fresh(S.get('index'), asof)
    vol = fresh(S.get('vol'), asof)
    exp = fresh(S.get('export'), asof)
    pc = fresh(S.get('put_call'), asof)
    cap = mac('capacity')
    capacity_hist = upto(S.get('capacity'), asof)
    if cap is not None and not (len(capacity_hist) and 50 <= capacity_hist.mean() <= 100):
        cap = None                     # survey balances / indexes: the 70% test applies to a utilization rate only
    est, gdp = mac('gdp_estimate'), mac('gdp')
    inp = dict(
        spreads={k: current(S.get(f'spread:{k}'), asof, STALE_MACRO) for k in (econ.get('spreads') or {})},
        capacity=cap, cpi=mac('cpi'), ppi=mac('ppi'), sahm=mac('sahm'), unemployment=mac('unemployment'),
        gdp_growth=gdp, gdp_change=(est - gdp) if est is not None and gdp is not None else None,
        index_drop=worst_day(idx, wd) if len(idx) > wd else None,
        index_rise=rise_from_low(idx, wd) if len(idx) > wd else None,
        vol_level=percentile_of_last(vol) if len(vol) else None,
        vol_change=larger_move(vol, wd) if len(vol) > wd else None,
        put_call=float(pc.iloc[-cfg['putcall_days']:].mean()) if len(pc) else None,
        transport=larger_move(fresh(S.get('transport'), asof), wd) if S.get('transport') is not None and len(fresh(S.get('transport'), asof)) > wd else None,
        export_move=change_over(exp, wd) if len(exp) > wd else None,
        export_side=(econ.get('export') or {}).get('side', ''))
    watch = bool(econ.get('watch'))
    if watch:                          # monitor-only: the curve and the crisis notes
        inp = {'spreads': inp['spreads']}
    rating = rating_state(data.get('ratings') or {}, asof) if econ.get('rating') else {'text': '', 'prev': '', 'signal': OK}
    notes = {'rating': {'text': rating['text'], 'signal': rating['signal']},
             'rating_prev': {'text': rating['prev'], 'signal': OK},
             'quake': quake_note(data.get('disasters'), econ.get('iso3', ''), asof, cfg),
             'outbreak': outbreak_note(data.get('outbreaks'), econ.get('who_names') or ([econ['name']] if econ.get('iso3') else []), asof, cfg),
             'conflict': conflict_note(data.get('conflict'), asof, cfg),
             'news': news_note(data.get('news'), asof, cfg)}
    ev = evaluate(inp, notes, cfg, watch)
    row = {}
    for k, _, _ in CHECKS:
        v = ev['values'].get(k)
        row[k] = math.nan if v is None else float(v)
        row[f'{k}_sig'] = ev['signals'].get(k, math.nan)
    for k, n in notes.items():
        row[f'{k}_sig'] = float(n['signal'])
    row.update(bear=ev['bear'], bull=ev['bull'], net=ev['net'], status=ev['status'])
    return row, {k: n['text'] for k, n in notes.items()}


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
    if econ.get('etf'):
        out['index'] = one(f"price:{econ['etf']}")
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
            ([f"price:{econ['etf']}"] if econ.get('etf') else []):
        if not p or p == 'computed':
            continue
        for q in p.split(' - '):
            ps.append(q.strip().partition('@')[0])
    return sorted(set(ps))
