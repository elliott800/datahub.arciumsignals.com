"""Data Hub bot: per-stock statistics from what the warehouse already records (no outside data).

Inputs, all point in time (each value stamped when it became public):
  facts    EDGAR financials per concept: 'q' = 3-month flows and balance-sheet instants, 'a' = fiscal years,
           each a frame of [avail, end, value]
  prices   the stock's daily closes, stamped after the close
  market   the market's daily closes (SPY), for beta
  rf       the risk-free rate in percent (FRED DGS10), stamped when published

Outputs, two frames of reference series:
  quarterly  stub (LTM) financials and balance-sheet ratios, one row per filing, stamped when it became public, with
             the earnings surprise: three-year average quarterly growth, the logarithmic expectation, the unexpected
             earnings, their standard deviation over the three years of quarters and the SUE (see sue())
  daily      price-based stats, one row per trading day: E/P, P/B, EV and its multiples, beta, CAPM, WACC and the
             DCF value

Enterprise value, the standard bridge from equity to the whole firm:
    EV = market cap + total debt + preferred equity + minority (noncontrolling) interest - cash - short-term investments
with market cap = price x shares outstanding. Its trading multiples: EV/EBITDA (the usual one), EV/EBIT, EV/revenue
and EV/FCF, each on the LTM figure and only where it is positive; price/EV = market cap / EV.
EPS: diluted EPS as reported, the latest quarter (eps_q) and the last four (eps_ltm), else LTM net income over
shares. Debt service coverage = EBITDA / (interest + debt due within a year).

Stubs, as the Playbook's valuation workflow defines them: the last fiscal year plus this year's quarters to date
minus the same quarters a year earlier, i.e. the latest four quarters with the fourth quarter derived as the
fiscal year minus its first three. EDGAR's cash-flow statements are year-to-date in 10-Qs, so a cash-flow item
without four 3-month quarters falls back to its last fiscal year.

DCF, as the Playbook lays it out: FCF = EBIT x (1 - tax) + D&A - capex - increase in net working capital; growth
from the last three years as a logarithmic rate; WACC with CAPM for the cost of equity and interest paid over debt
for the cost of debt; a terminal value; the present value; and a range from beta +/- BETA_SHOCK.
"""
from __future__ import annotations

import math

import numpy as np
import pandas as pd

ERP = 0.055                 # equity risk premium for CAPM
TERMINAL_GROWTH = 0.025
YEARS = 5                   # projection years before the terminal value
BETA_WINDOW = 504           # trading days of daily returns (two years)
BETA_SHOCK = 0.25           # the DCF range: beta minus and plus this
GROWTH_CLIP = (-0.05, 0.15)
TAX_DEFAULT, TAX_CLIP = 0.21, (0.0, 0.35)
DAY = pd.Timedelta(days=1)

FLOWS = {'revenue': 'Revenues', 'ebit': 'OperatingIncomeLoss', 'net_income': 'NetIncomeLoss',
         'da': 'DepreciationDepletionAndAmortization', 'interest': 'InterestExpense', 'tax': 'IncomeTaxExpenseBenefit',
         'ocf': 'NetCashProvidedByUsedInOperatingActivities', 'capex': 'PaymentsToAcquirePropertyPlantAndEquipment',
         'dividends': 'PaymentsOfDividends', 'eps': 'EarningsPerShareDiluted'}
BALANCES = {'assets': 'Assets', 'current_assets': 'AssetsCurrent', 'cash': 'CashAndCashEquivalentsAtCarryingValue',
            'short_investments': 'ShortTermInvestments', 'receivables': 'AccountsReceivableNetCurrent',
            'liabilities': 'Liabilities', 'current_liabilities': 'LiabilitiesCurrent', 'long_debt': 'LongTermDebt',
            'current_debt': 'LongTermDebtCurrent', 'equity': 'StockholdersEquity', 'preferred': 'PreferredStockValue',
            'minority_interest': 'MinorityInterest'}
SHARES = ['EntityCommonStockSharesOutstanding', 'CommonStockSharesOutstanding', 'WeightedAverageNumberOfDilutedSharesOutstanding']

QUARTERLY_COLUMNS = ['revenue_ltm', 'ebit_ltm', 'ebitda_ltm', 'net_income_ltm', 'ocf_ltm', 'capex_ltm', 'fcf_ltm',
                     'interest_ltm', 'dividends_ltm', 'tax_rate', 'total_assets', 'current_assets', 'current_liabilities',
                     'total_liabilities', 'cash', 'total_debt', 'equity', 'shares', 'roe', 'debt_to_assets', 'debt_ratio',
                     'debt_to_ebitda', 'interest_coverage', 'current_ratio', 'quick_ratio', 'liquidation_value_ps',
                     'liquidation_value_strict_ps', 'revenue_growth_yoy', 'earnings_growth_yoy', 'fcf_growth', 'cost_of_debt',
                     'earnings_q', 'earnings_growth_3y_avg_q', 'earnings_expected_q', 'unexpected_earnings',
                     'unexpected_earnings_std', 'sue', 'eps_q', 'eps_ltm', 'short_investments', 'preferred_equity',
                     'minority_interest', 'debt_service_coverage']
SUE_QUARTERS = 12           # three years of quarters behind each SUE
DAILY_COLUMNS = ['price', 'market_cap', 'shares_outstanding', 'share_float', 'float_pct', 'earnings_yield', 'pe', 'price_to_book', 'enterprise_value', 'ev_to_ebitda',
                 'ev_to_ebit', 'ev_to_revenue', 'ev_to_fcf', 'price_to_ev', 'dividend_yield', 'beta', 'risk_free', 'capm_return', 'wacc', 'dcf_value_ps', 'dcf_low_ps', 'dcf_high_ps',
                 'dcf_upside', 'price_to_dcf']

EMPTY = pd.DataFrame(columns=['avail', 'end', 'value'])


def _frame(facts: dict, concept: str, kind: str) -> pd.DataFrame:
    f = (facts.get(concept) or {}).get(kind)
    if f is None or f.empty:
        return EMPTY.copy()
    f = f.dropna(subset=['value']).copy()
    f['avail'] = pd.to_datetime(f['avail'], utc=True)
    f['end'] = pd.to_datetime(f['end'], utc=True)
    return f.sort_values(['avail', 'end']).reset_index(drop=True)


def quarters(q: pd.DataFrame, a: pd.DataFrame) -> pd.DataFrame:
    """3-month values by period end, each fiscal year's fourth quarter derived as the year minus its first three
    (available when the 10-K is). -> [end, value, avail]"""
    rows = [(r.end, float(r.value), r.avail) for r in q.itertuples()]
    for r in a.itertuples():
        inside = q[(q['end'] > r.end - pd.Timedelta(days=372) + pd.Timedelta(days=20)) & (q['end'] < r.end - pd.Timedelta(days=20))]
        inside = inside.drop_duplicates('end')
        if len(inside) == 3 and not ((q['end'] - r.end).abs() < pd.Timedelta(days=20)).any():
            rows.append((r.end, float(r.value) - float(inside['value'].sum()), max(r.avail, inside['avail'].max())))
    out = pd.DataFrame(rows, columns=['end', 'value', 'avail'])
    return out.sort_values(['end', 'avail']).drop_duplicates('end', keep='first').reset_index(drop=True)


def ltm(q: pd.DataFrame, a: pd.DataFrame, times: pd.DatetimeIndex) -> pd.Series:
    """The stub (last twelve months) known at each time: the latest four consecutive quarters, else the last fiscal
    year (cash-flow items, which 10-Qs report year-to-date)."""
    qs = quarters(q, a)
    out = []
    for t in times:
        known = qs[qs['avail'] <= t].tail(4)
        span = (known['end'].iloc[-1] - known['end'].iloc[0]) if len(known) == 4 else None
        fy = a[a['avail'] <= t]
        fy_last = fy.loc[fy['end'].idxmax()] if len(fy) else None
        if span is not None and pd.Timedelta(days=240) <= span <= pd.Timedelta(days=310) \
                and (fy_last is None or known['end'].iloc[-1] >= fy_last['end']):
            out.append(float(known['value'].sum()))
        elif fy_last is not None:
            out.append(float(fy_last['value']))
        else:
            out.append(np.nan)
    return pd.Series(out, index=times, dtype='float64')


def yoy(q: pd.DataFrame, a: pd.DataFrame, times: pd.DatetimeIndex) -> pd.Series:
    """Growth of the latest quarter over the same quarter a year earlier, as known at each time."""
    qs = quarters(q, a)
    out = []
    for t in times:
        known = qs[qs['avail'] <= t]
        if known.empty:
            out.append(np.nan)
            continue
        last = known.iloc[-1]
        prior = known[(known['end'] - (last['end'] - pd.Timedelta(days=365))).abs() <= pd.Timedelta(days=20)]
        p = float(prior['value'].iloc[-1]) if len(prior) else np.nan
        out.append(float(last['value']) / p - 1 if p and p > 0 else np.nan)
    return pd.Series(out, index=times, dtype='float64')


def _trend(values: np.ndarray) -> float:
    """Quarterly log growth rate from a log-linear fit with a level per quarter of the year
    (ln x_i = season level + b i), over positive values; 0 when too few. The season levels keep a strong quarter
    (e.g. December) from tilting the trend."""
    i = np.arange(len(values), dtype='float64')
    ok = values > 0
    if ok.sum() < max(8, len(values) * 2 // 3):
        return 0.0
    x = np.column_stack([i] + [(i % 4 == k).astype('float64') for k in range(4)])[ok]
    coef, *_ = np.linalg.lstsq(x, np.log(values[ok]), rcond=None)
    return float(coef[0])


def sue(q: pd.DataFrame, a: pd.DataFrame, times: pd.DatetimeIndex) -> pd.DataFrame:
    """Standardised unexpected earnings for the latest quarter known at each time.

    window     the SUE_QUARTERS quarters before the latest one (three years)
    growth     the window's average quarterly growth: exp(mean of quarter-on-quarter log changes) - 1
    trend b    the quarterly log growth of a log-linear fit over the window, with a level per quarter of the year
    expected   the same quarter a year earlier grown by the trend for four quarters: Q[t-4] x exp(4b)
               (logarithmic projection that keeps the seasons)
    std        the standard deviation of the window's own unexpected earnings, Q[i] - Q[i-4] x exp(4b)
    SUE        (actual - expected) / std
    """
    qs = quarters(q, a)
    cols = ['earnings_q', 'earnings_growth_3y_avg_q', 'earnings_expected_q', 'unexpected_earnings', 'unexpected_earnings_std', 'sue']
    out = []
    for t in times:
        known = qs[qs['avail'] <= t]['value'].to_numpy(dtype='float64')
        row = [np.nan] * len(cols)
        if len(known):
            row[0] = known[-1]
        if len(known) >= SUE_QUARTERS + 5:                          # the window, plus a year before it for its errors
            window = known[-SUE_QUARTERS - 1:-1]
            last13 = known[-SUE_QUARTERS - 1:]
            if (last13 > 0).all():
                row[1] = math.exp(float(np.mean(np.diff(np.log(last13))))) - 1
            b = _trend(window)
            lift = math.exp(4 * b)
            expected = known[-5] * lift
            hist = known[-SUE_QUARTERS - 5:]                       # 16 quarters: each window quarter and its year-ago
            errors = hist[4:-1] - hist[:-5] * lift
            std = float(np.std(errors, ddof=1)) if len(errors) > 1 else np.nan
            row[2], row[3], row[4] = expected, known[-1] - expected, std
            row[5] = (known[-1] - expected) / std if std and std > 0 else np.nan
        out.append(row)
    return pd.DataFrame(out, index=times, columns=cols)


def latest(q: pd.DataFrame, times: pd.DatetimeIndex) -> pd.Series:
    """A balance-sheet value as known at each time (the most recently published)."""
    if q.empty:
        return pd.Series(np.nan, index=times, dtype='float64')
    s = pd.Series(q['value'].to_numpy(dtype='float64'), index=pd.DatetimeIndex(q['avail']))
    s = s[~s.index.duplicated(keep='last')].sort_index()
    return s.reindex(times, method='ffill')


def asof(s: pd.Series, times: pd.DatetimeIndex) -> pd.Series:
    if s is None or s.empty:
        return pd.Series(np.nan, index=times, dtype='float64')
    s = s[~s.index.duplicated(keep='last')].sort_index()
    return s.reindex(times, method='ffill')


def _div(a, b):
    a, b = pd.Series(a, dtype='float64'), pd.Series(b, dtype='float64')
    return a.where(b.abs() > 0) / b.where(b.abs() > 0)


def fundamentals(facts: dict, times: pd.DatetimeIndex) -> pd.DataFrame:
    """The quarterly frame at the given times (each filing's availability)."""
    f = pd.DataFrame(index=times)
    for k, c in FLOWS.items():
        f[f'{k}_ltm'] = ltm(_frame(facts, c, 'q'), _frame(facts, c, 'a'), times)
    for k, c in BALANCES.items():
        f[k] = latest(_frame(facts, c, 'q'), times)
    shares = pd.Series(np.nan, index=times, dtype='float64')
    for c in SHARES:
        shares = shares.fillna(latest(_frame(facts, c, 'q'), times))
    rev_q, rev_a = _frame(facts, FLOWS['revenue'], 'q'), _frame(facts, FLOWS['revenue'], 'a')
    ni_q, ni_a = _frame(facts, FLOWS['net_income'], 'q'), _frame(facts, FLOWS['net_income'], 'a')

    out = pd.DataFrame(index=times)
    out['revenue_ltm'], out['ebit_ltm'] = f['revenue_ltm'], f['ebit_ltm']
    out['ebitda_ltm'] = f['ebit_ltm'] + f['da_ltm'].fillna(0)
    out['net_income_ltm'], out['ocf_ltm'], out['capex_ltm'] = f['net_income_ltm'], f['ocf_ltm'], f['capex_ltm']
    out['interest_ltm'], out['dividends_ltm'] = f['interest_ltm'], f['dividends_ltm']
    pretax = f['net_income_ltm'] + f['tax_ltm']
    out['tax_rate'] = _div(f['tax_ltm'], pretax).clip(*TAX_CLIP).fillna(TAX_DEFAULT)
    out['total_assets'], out['current_assets'], out['current_liabilities'] = f['assets'], f['current_assets'], f['current_liabilities']
    out['total_liabilities'] = f['liabilities'].fillna(f['assets'] - f['equity'])
    out['cash'] = f['cash']
    out['total_debt'] = f[['long_debt', 'current_debt']].sum(axis=1, min_count=1)
    out['equity'], out['shares'] = f['equity'], shares
    out['roe'] = _div(f['net_income_ltm'], f['equity'])
    out['debt_to_assets'] = _div(out['total_debt'], f['assets'])
    out['debt_ratio'] = _div(out['total_liabilities'], f['assets'])
    out['debt_to_ebitda'] = _div(out['total_debt'], out['ebitda_ltm'])
    out['interest_coverage'] = _div(f['ebit_ltm'], f['interest_ltm'])
    out['debt_service_coverage'] = _div(out['ebitda_ltm'], f['interest_ltm'].fillna(0) + f['current_debt'].fillna(0))
    eps_q, eps_a = _frame(facts, FLOWS['eps'], 'q'), _frame(facts, FLOWS['eps'], 'a')
    eq = quarters(eps_q, eps_a)
    out['eps_q'] = asof(pd.Series(eq['value'].to_numpy(dtype='float64'), index=pd.DatetimeIndex(eq['avail'])), times)         if len(eq) else np.nan
    out['eps_ltm'] = f['eps_ltm'].fillna(_div(f['net_income_ltm'], shares))
    out['short_investments'], out['preferred_equity'] = f['short_investments'], f['preferred']
    out['minority_interest'] = f['minority_interest']
    out['current_ratio'] = _div(f['current_assets'], f['current_liabilities'])
    quick = f[['cash', 'short_investments', 'receivables']].sum(axis=1, min_count=1)
    out['quick_ratio'] = _div(quick, f['current_liabilities'])
    out['liquidation_value_ps'] = _div(f['current_assets'] - f['current_liabilities'], shares)
    out['liquidation_value_strict_ps'] = _div(f['current_assets'] - out['total_liabilities'], shares)
    out['revenue_growth_yoy'] = yoy(rev_q, rev_a, times)
    out['earnings_growth_yoy'] = yoy(ni_q, ni_a, times)
    s = sue(ni_q, ni_a, times)
    for c in s.columns:
        out[c] = s[c]
    # FCF = EBIT x (1 - tax) + D&A - capex - increase in net working capital (over the year)
    nwc = (f['current_assets'] - f['cash'].fillna(0) - f['short_investments'].fillna(0)) \
        - (f['current_liabilities'] - f['current_debt'].fillna(0))
    nwc_year_ago = asof(pd.Series(nwc.to_numpy(), index=times), times - pd.Timedelta(days=365))
    nwc_year_ago.index = times
    d_nwc = (nwc - nwc_year_ago).fillna(0)
    out['fcf_ltm'] = f['ebit_ltm'] * (1 - out['tax_rate']) + f['da_ltm'].fillna(0) - f['capex_ltm'].fillna(0) - d_nwc
    # growth: the last three years as a logarithmic rate (FCF, else revenue), clipped
    growth = []
    for t in times:
        g = np.nan
        for col in ('fcf_ltm', 'revenue_ltm'):
            now = out[col].get(t)
            then = asof(out[col], pd.DatetimeIndex([t - pd.Timedelta(days=3 * 365)])).iloc[0]
            if now and then and now > 0 and then > 0:
                g = math.exp(math.log(now / then) / 3) - 1
                break
        growth.append(g)
    out['fcf_growth'] = pd.Series(growth, index=times).clip(*GROWTH_CLIP)
    out['cost_of_debt'] = _div(f['interest_ltm'], out['total_debt']).clip(0, 0.15)
    return out[QUARTERLY_COLUMNS]


def float_shares(public_float: pd.DataFrame, prices: pd.Series, times: pd.DatetimeIndex) -> pd.Series:
    """Float in shares as known at each time: the 10-K cover's public float (dollars, as of the end of the second
    fiscal quarter) over the close on that date."""
    if public_float.empty or prices.empty:
        return pd.Series(np.nan, index=times, dtype='float64')
    px = asof(prices, pd.DatetimeIndex(public_float['end'] + pd.Timedelta(hours=23)))
    shares = pd.Series(public_float['value'].to_numpy(dtype='float64') / px.to_numpy(), index=pd.DatetimeIndex(public_float['avail']))
    return asof(shares.dropna(), times)


def beta(prices: pd.Series, market: pd.Series) -> pd.Series:
    """Rolling beta of daily returns against the market (BETA_WINDOW days, at least half of them)."""
    df = pd.concat({'s': prices, 'm': market}, axis=1).dropna()
    r = df.pct_change()
    cov = r['s'].rolling(BETA_WINDOW, min_periods=BETA_WINDOW // 2).cov(r['m'])
    var = r['m'].rolling(BETA_WINDOW, min_periods=BETA_WINDOW // 2).var()
    return (cov / var).reindex(prices.index)


def dcf(fq: pd.DataFrame, price: pd.Series, mcap: pd.Series, rf: pd.Series, b: pd.Series) -> pd.Series:
    """Equity value per share from the Playbook's DCF, vectorised over days."""
    fcf, g, tax = fq['fcf_ltm'], fq['fcf_growth'].fillna(0), fq['tax_rate']
    debt, cash = fq['total_debt'].fillna(0), fq['cash'].fillna(0)
    re = rf + b * ERP
    rd = fq['cost_of_debt'].fillna(rf)
    total = mcap + debt
    w = (mcap / total) * re + (debt / total) * rd * (1 - tax)
    pv = sum(fcf * (1 + g) ** k / (1 + w) ** k for k in range(1, YEARS + 1))
    ok = (w - TERMINAL_GROWTH) > 0.005
    tv = (fcf * (1 + g) ** YEARS * (1 + TERMINAL_GROWTH) / (w - TERMINAL_GROWTH)).where(ok)
    ev = pv + tv / (1 + w) ** YEARS
    per_share = (ev - debt + cash) / fq['shares']
    return per_share.where((fcf > 0) & ok & (fq['shares'] > 0))


def enterprise_value(mcap: pd.Series, fq: pd.DataFrame) -> pd.Series:
    """Market cap + debt + preferred + minority interest - cash - short-term investments (missing items count 0)."""
    z = lambda c: fq[c].fillna(0)  # noqa: E731
    return mcap + z('total_debt') + z('preferred_equity') + z('minority_interest') - z('cash') - z('short_investments')


def compute(facts: dict, prices: pd.Series, market: pd.Series, rf: pd.Series) -> dict[str, pd.DataFrame]:
    """-> {'quarterly': frame, 'daily': frame}, both indexed by when each row's inputs were all public."""
    events = sorted({t for parts in facts.values() for k in ('q', 'a') if parts.get(k) is not None and not parts[k].empty
                     for t in pd.to_datetime(parts[k]['avail'], utc=True)})
    if not events:
        raise ValueError('no EDGAR financials recorded for this stock yet')
    tq = pd.DatetimeIndex(events, name='available')
    quarterly = fundamentals(facts, tq)
    all_prices = prices.dropna().sort_index()
    prices = all_prices[all_prices.index >= tq[0]]
    if prices.empty:
        return {'quarterly': quarterly}
    td = pd.DatetimeIndex(prices.index, name='available')
    fq = quarterly.reindex(td, method='ffill')
    b = beta(prices, market.dropna().sort_index().reindex(td, method='ffill'))
    r = asof(rf, td) / 100.0
    d = pd.DataFrame(index=td)
    d['price'] = prices
    d['market_cap'] = prices * fq['shares']
    d['shares_outstanding'] = fq['shares']
    d['share_float'] = float_shares(_frame(facts, 'EntityPublicFloat', 'q'), all_prices, td)
    d['float_pct'] = _div(d['share_float'], d['shares_outstanding'])
    d['earnings_yield'] = _div(fq['net_income_ltm'], d['market_cap'])
    d['pe'] = _div(d['market_cap'], fq['net_income_ltm']).where(fq['net_income_ltm'] > 0)
    d['price_to_book'] = _div(d['market_cap'], fq['equity'])
    d['enterprise_value'] = enterprise_value(d['market_cap'], fq)
    ev = d['enterprise_value']
    d['ev_to_ebitda'] = _div(ev, fq['ebitda_ltm']).where(fq['ebitda_ltm'] > 0)
    d['ev_to_ebit'] = _div(ev, fq['ebit_ltm']).where(fq['ebit_ltm'] > 0)
    d['ev_to_revenue'] = _div(ev, fq['revenue_ltm']).where(fq['revenue_ltm'] > 0)
    d['ev_to_fcf'] = _div(ev, fq['fcf_ltm']).where(fq['fcf_ltm'] > 0)
    d['price_to_ev'] = _div(d['market_cap'], ev).where(ev > 0)
    d['dividend_yield'] = _div(fq['dividends_ltm'], d['market_cap'])
    d['beta'], d['risk_free'] = b, r
    d['capm_return'] = r + b * ERP
    total = d['market_cap'] + fq['total_debt'].fillna(0)
    d['wacc'] = (d['market_cap'] / total) * d['capm_return'] \
        + (fq['total_debt'].fillna(0) / total) * fq['cost_of_debt'].fillna(r) * (1 - fq['tax_rate'])
    d['dcf_value_ps'] = dcf(fq, prices, d['market_cap'], r, b)
    lo, hi = dcf(fq, prices, d['market_cap'], r, b + BETA_SHOCK), dcf(fq, prices, d['market_cap'], r, b - BETA_SHOCK)
    d['dcf_low_ps'], d['dcf_high_ps'] = np.fmin(lo, hi), np.fmax(lo, hi)
    d['dcf_upside'] = _div(d['dcf_value_ps'], prices) - 1
    d['price_to_dcf'] = _div(prices, d['dcf_value_ps']).where(d['dcf_value_ps'] > 0)
    d = d.dropna(subset=['market_cap'])
    return {'quarterly': quarterly, 'daily': d[DAILY_COLUMNS]}
