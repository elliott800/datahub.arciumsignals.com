"""Options scanner: rank option contracts from the chains the Data Hub records (wh_options).

Every scan applies four filters:
  min open interest, max implied volatility, max premium (dollars per contract, ask x 100), and target days.
  Target days are at least 4. Each ticker's expiry is the nearest one more than target days away; only
  contracts of that expiry are ranked.

Then one of three rankings:
  bet       maximize delta/theta, then minimize the bid-ask spread %
  mm        minimize theta/premium, then maximize min(spread %, 5x) x volume
  measure   maximize delta/theta, then daily standard deviation/delta, then minimize spread %
It lists the top N calls, puts or both.

Greeks are Black-Scholes, computed from each contract's implied volatility, with the latest recorded fed funds
rate (FRED DFF) as the risk-free rate. delta/theta and theta/premium use their absolute values; theta is per day.
The daily standard deviation is in dollars: the underlying's last 20 daily log returns (Data Hub daily bars) x spot.

    python hub_services/scanners/options_scanner.py --mode bet --side both --top 20 \\
        --min-oi 100 --max-iv 80 --max-premium 500 --target-days 14 [--tickers SPY,QQQ | (all recorded)] [--json]
"""
from __future__ import annotations

import argparse
import json
import math
import os
import sys
from datetime import date, datetime, timezone

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
from hub_services.common import pg  # noqa: E402

MODES = ('bet', 'mm', 'measure')
SIDES = ('calls', 'puts', 'both')
SPREAD_CAP = 5.0                       # mm: spread % counts at most 5x (500%)
STD_DAYS = 20


def _ncdf(x: float) -> float:
    return 0.5 * (1 + math.erf(x / math.sqrt(2)))


def _npdf(x: float) -> float:
    return math.exp(-x * x / 2) / math.sqrt(2 * math.pi)


def greeks(side: str, spot: float, strike: float, years: float, iv: float, r: float) -> tuple[float, float] | None:
    """(delta, theta per day) by Black-Scholes, no dividends; None when the inputs can't price."""
    if spot <= 0 or strike <= 0 or years <= 0 or iv <= 0:
        return None
    sq = iv * math.sqrt(years)
    d1 = (math.log(spot / strike) + (r + iv * iv / 2) * years) / sq
    d2 = d1 - sq
    decay = -spot * _npdf(d1) * iv / (2 * math.sqrt(years))
    if side == 'C':
        return _ncdf(d1), (decay - r * strike * math.exp(-r * years) * _ncdf(d2)) / 365
    return _ncdf(d1) - 1, (decay + r * strike * math.exp(-r * years) * _ncdf(-d2)) / 365


def risk_free(c) -> float:
    row = c.execute("""
        SELECT v.value FROM wh_hooks h JOIN wh_series s ON s.hook_id = h.hook_id AND s.field = 'value'
        JOIN wh_values v ON v.series_id = s.series_id
        WHERE h.connection_name = 'fred' AND h.params->>'series_id' IN ('DFF', 'FEDFUNDS') AND v.value IS NOT NULL
        ORDER BY (h.params->>'series_id' = 'DFF') DESC, v.ts DESC LIMIT 1""").fetchone()
    return float(row['value']) / 100 if row else 0.04


def daily_std(c, ticker: str) -> float | None:
    """Standard deviation of the last STD_DAYS daily log returns (a fraction), from any source's daily bars."""
    s = c.execute("""
        SELECT s.series_id FROM wh_series s JOIN wh_hooks h ON h.hook_id = s.hook_id
        WHERE s.store = 'ohlcv' AND h.key LIKE '%%candles' AND h.params->>'data_rate' = 'D'
          AND upper(coalesce(h.params->>'instrument', h.params->>'ticker')) = %s
        ORDER BY s.n_rows DESC NULLS LAST LIMIT 1""", (ticker,)).fetchone()
    if not s:
        return None
    closes = [float(r['close']) for r in c.execute(
        "SELECT close FROM wh_ohlcv WHERE series_id = %s ORDER BY ts DESC LIMIT %s", (s['series_id'], STD_DAYS + 1)).fetchall()]
    rets = [math.log(a / b) for a, b in zip(closes[:-1], closes[1:]) if a > 0 and b > 0]
    if len(rets) < 5:
        return None
    m = sum(rets) / len(rets)
    return math.sqrt(sum((x - m) ** 2 for x in rets) / (len(rets) - 1))


def recorded_tickers(c) -> list[str]:
    return [r['t'] for r in c.execute("""
        SELECT DISTINCT upper(h.params->>'ticker') AS t FROM wh_series s JOIN wh_hooks h ON h.hook_id = s.hook_id
        WHERE s.store = 'options' AND s.n_rows > 0 ORDER BY 1""").fetchall()]


def chain_for(c, ticker: str, target_days: int, today: date):
    """The nearest expiry more than target_days away, and its contracts from the newest snapshot that has it."""
    series = [r['series_id'] for r in c.execute("""
        SELECT s.series_id FROM wh_series s JOIN wh_hooks h ON h.hook_id = s.hook_id
        WHERE s.store = 'options' AND upper(h.params->>'ticker') = %s""", (ticker,)).fetchall()]
    if not series:
        return None, None, 'no option chains recorded'
    exp = c.execute("""
        SELECT expiry, max(ts) AS ts FROM wh_options WHERE series_id = ANY(%s) AND expiry > %s
          AND ts > now() - interval '4 days'
        GROUP BY expiry ORDER BY expiry LIMIT 1""", (series, date.fromordinal(today.toordinal() + target_days))).fetchone()
    if not exp:
        return None, None, f'no recorded expiry more than {target_days} days out (in the last 4 days of snapshots)'
    rows = c.execute("""
        SELECT ts, expiry, side, strike, last, bid, ask, volume, open_interest, iv, spot FROM wh_options
        WHERE series_id = ANY(%s) AND expiry = %s AND ts = %s ORDER BY side, strike""", (series, exp['expiry'], exp['ts'])).fetchall()
    return exp, rows, None


def scan(mode: str, side: str, top: int, min_oi: float, max_iv: float, max_premium: float, target_days: int,
         tickers: list[str] | None = None) -> dict:
    if mode not in MODES:
        raise ValueError(f'mode must be one of {MODES}')
    if side not in SIDES:
        raise ValueError(f'side must be one of {SIDES}')
    target_days = max(4, int(target_days))
    today = datetime.now(timezone.utc).date()
    out = {'asof': datetime.now(timezone.utc).isoformat(timespec='seconds'), 'mode': mode, 'side': side, 'top': top,
           'filters': {'min_oi': min_oi, 'max_iv_pct': max_iv, 'max_premium': max_premium, 'target_days': target_days},
           'rows': [], 'expiries': {}, 'skipped': []}
    want = {'calls': {'C'}, 'puts': {'P'}, 'both': {'C', 'P'}}[side]
    with pg.conn() as c:
        r = risk_free(c)
        out['risk_free'] = round(r, 5)
        names = [t.strip().upper() for t in (tickers or []) if t.strip()] or recorded_tickers(c)
        if not names:
            out['skipped'].append({'ticker': '(all)', 'reason': 'the Data Hub has no option chains recorded yet'})
        cands = []
        for t in names:
            exp, rows, why = chain_for(c, t, target_days, today)
            if why:
                out['skipped'].append({'ticker': t, 'reason': why}); continue
            std = daily_std(c, t)
            dte = (exp['expiry'] - today).days
            out['expiries'][t] = {'expiry': exp['expiry'].isoformat(), 'days': dte, 'snapshot': exp['ts'].isoformat(timespec='minutes'),
                                  'daily_std_pct': round(std * 100, 3) if std else None}
            years = max(dte, 0.5) / 365
            for o in rows:
                if o['side'] not in want:
                    continue
                bid, ask, iv, spot = (float(o[k]) if o[k] is not None else None for k in ('bid', 'ask', 'iv', 'spot'))
                oi, vol = float(o['open_interest'] or 0), float(o['volume'] or 0)
                if not iv or not spot or oi < min_oi or iv * 100 > max_iv:
                    continue
                price = ask if ask and ask > 0 else float(o['last'] or 0)
                premium = price * 100
                if premium <= 0 or premium > max_premium:
                    continue
                g = greeks(o['side'], spot, float(o['strike']), years, iv, r)
                if not g or g[1] == 0 or g[0] == 0:
                    continue
                delta, theta = g
                mid = (bid + ask) / 2 if bid and ask and bid > 0 else None
                spread = (ask - bid) / mid if mid else None
                dstd = std * spot if std else None
                cands.append({
                    'ticker': t, 'side': 'call' if o['side'] == 'C' else 'put', 'strike': float(o['strike']),
                    'expiry': exp['expiry'].isoformat(), 'days': dte, 'spot': round(spot, 2),
                    'bid': bid, 'ask': ask, 'premium': round(premium, 2), 'iv_pct': round(iv * 100, 2),
                    'open_interest': int(oi), 'volume': int(vol), 'delta': round(delta, 4), 'theta': round(theta, 4),
                    'delta_theta': round(abs(delta) / abs(theta), 3), 'theta_premium': round(abs(theta) * 100 / premium, 5),
                    'spread_pct': round(spread * 100, 2) if spread is not None else None,
                    'spread_x_volume': round(min(spread, SPREAD_CAP) * vol, 2) if spread is not None else None,
                    'std_delta': round(dstd / abs(delta), 3) if dstd else None,
                })
    big = float('inf')
    if mode == 'bet':
        key = lambda x: (-x['delta_theta'], x['spread_pct'] if x['spread_pct'] is not None else big)
    elif mode == 'mm':
        key = lambda x: (x['theta_premium'], -(x['spread_x_volume'] or 0))
    else:
        key = lambda x: (-x['delta_theta'], -(x['std_delta'] or -big), x['spread_pct'] if x['spread_pct'] is not None else big)
    ranked = sorted(cands, key=key)
    if side == 'both':
        out['rows'] = [x for x in ranked if x['side'] == 'call'][:top] + [x for x in ranked if x['side'] == 'put'][:top]
    else:
        out['rows'] = ranked[:top]
    out['considered'] = len(cands)
    return out


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument('--mode', choices=MODES, default='bet')
    ap.add_argument('--side', choices=SIDES, default='both')
    ap.add_argument('--top', type=int, default=20)
    ap.add_argument('--min-oi', type=float, default=100)
    ap.add_argument('--max-iv', type=float, default=100, help='percent')
    ap.add_argument('--max-premium', type=float, default=500, help='dollars per contract')
    ap.add_argument('--target-days', type=int, default=14)
    ap.add_argument('--tickers', default='', help='comma-separated; empty = every ticker with recorded chains')
    ap.add_argument('--json', action='store_true')
    a = ap.parse_args()
    res = scan(a.mode, a.side, max(1, min(a.top, 200)), a.min_oi, a.max_iv, a.max_premium, a.target_days,
               [t for t in a.tickers.split(',') if t.strip()])
    if a.json:
        print(json.dumps(res, default=str))
    else:
        for row in res['rows']:
            print(row)
        for s in res['skipped']:
            print('skipped', s)
    return 0


if __name__ == '__main__':
    sys.exit(main())
