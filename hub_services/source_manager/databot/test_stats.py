"""Data Hub bot statistics on a small made-up company whose answers can be checked by hand.

    python -m pytest hub_services/source_manager/databot/test_stats.py -q
"""
import math

import numpy as np
import pandas as pd
import pytest

from hub_services.source_manager.databot import stats

T = lambda s: pd.Timestamp(s, tz='UTC')  # noqa: E731


def rows(*r):
    return pd.DataFrame([{'avail': T(a), 'end': T(e), 'value': v} for a, e, v in r])


def company():
    """FY = calendar year. Quarters of 2025 earn 10, 10, 10 and the year 50, so Q4 = 20 (known with the 10-K)."""
    ni_q = rows(('2025-05-01', '2025-03-31', 10), ('2025-08-01', '2025-06-30', 10), ('2025-11-01', '2025-09-30', 10),
                ('2026-05-01', '2026-03-31', 15))
    ni_a = rows(('2026-02-15', '2025-12-31', 50))
    bal = lambda v: rows(('2025-11-01', '2025-09-30', v), ('2026-02-15', '2025-12-31', v), ('2026-05-01', '2026-03-31', v))  # noqa: E731
    return {
        'NetIncomeLoss': {'q': ni_q, 'a': ni_a},
        'Revenues': {'q': ni_q.assign(value=ni_q['value'] * 10), 'a': ni_a.assign(value=500)},
        'OperatingIncomeLoss': {'q': ni_q.assign(value=ni_q['value'] * 1.5), 'a': ni_a.assign(value=75)},
        'IncomeTaxExpenseBenefit': {'q': ni_q.assign(value=ni_q['value'] * 0.25), 'a': ni_a.assign(value=12.5)},
        'Assets': {'q': bal(1000)}, 'AssetsCurrent': {'q': bal(300)}, 'LiabilitiesCurrent': {'q': bal(150)},
        'Liabilities': {'q': bal(600)}, 'StockholdersEquity': {'q': bal(400)},
        'CashAndCashEquivalentsAtCarryingValue': {'q': bal(100)}, 'AccountsReceivableNetCurrent': {'q': bal(50)},
        'LongTermDebt': {'q': bal(200)}, 'LongTermDebtCurrent': {'q': bal(50)},
        'EntityCommonStockSharesOutstanding': {'q': bal(10)},
        'EntityPublicFloat': {'q': rows(('2026-02-15', '2026-01-30', 900.0))},   # $900 of float on Jan 30
    }


def test_fourth_quarter_is_the_year_minus_its_first_three():
    f = company()['NetIncomeLoss']
    q = stats.quarters(f['q'], f['a'])
    q4 = q[q['end'] == T('2025-12-31')]
    assert float(q4['value'].iloc[0]) == 20 and q4['avail'].iloc[0] == T('2026-02-15')


def test_stub_is_the_last_four_quarters_as_known_then():
    f = company()['NetIncomeLoss']
    times = pd.DatetimeIndex([T('2025-11-02'), T('2026-02-16'), T('2026-05-02')])
    s = stats.ltm(f['q'], f['a'], times)
    assert math.isnan(s.iloc[0])                 # three quarters, no fiscal year yet
    assert s.iloc[1] == 50                       # Q1-Q4 2025 (Q4 derived) = the year
    assert s.iloc[2] == 55                       # Q2-Q4 2025 + Q1 2026: 10 + 10 + 20 + 15


def test_balance_ratios_and_growth():
    times = pd.DatetimeIndex([T('2026-05-02')])
    f = stats.fundamentals(company(), times).iloc[0]
    assert f['total_debt'] == 250 and f['debt_to_assets'] == 0.25 and f['debt_ratio'] == 0.6
    assert f['current_ratio'] == 2 and f['quick_ratio'] == 1          # (100 + 50) / 150
    assert f['roe'] == pytest.approx(55 / 400)
    assert f['liquidation_value_ps'] == 15 and f['liquidation_value_strict_ps'] == -30
    assert f['earnings_growth_yoy'] == pytest.approx(0.5)              # Q1 2026 15 over Q1 2025 10
    assert f['tax_rate'] == pytest.approx(13.75 / 68.75)


def test_daily_stats_use_only_what_was_public():
    days = pd.date_range('2026-01-02 21:00', '2026-05-29 21:00', freq='B', tz='UTC')
    prices = pd.Series(np.linspace(100, 120, len(days)), index=days)
    market = pd.Series(np.linspace(500, 520, len(days)), index=days)
    rf = pd.Series([4.0], index=[T('2025-12-31')])
    out = stats.compute(company(), prices, market, rf)
    d = out['daily']
    before, after = d.loc[d.index < T('2026-05-01')].iloc[-1], d.loc[d.index > T('2026-05-02')].iloc[0]
    assert before['earnings_yield'] == pytest.approx(50 / before['market_cap'])
    assert after['earnings_yield'] == pytest.approx(55 / after['market_cap'])
    assert after['price_to_book'] == pytest.approx(after['market_cap'] / 400)
    assert after['enterprise_value'] == pytest.approx(after['market_cap'] + 250 - 100)
    assert after['risk_free'] == pytest.approx(0.04)
    assert after['shares_outstanding'] == 10 and after['market_cap'] == pytest.approx(after['price'] * 10)
    assert math.isnan(d.loc[d.index < T('2026-02-15')].iloc[-1]['share_float'])   # the 10-K isn't out until Feb 15...
    px = prices[prices.index <= T('2026-01-30 23:00')].iloc[-1]
    assert d.loc[d.index > T('2026-02-16')].iloc[0]['share_float'] == pytest.approx(900 / px)   # ...then $900 / that day's close
    assert after['float_pct'] == pytest.approx(900 / px / 10)
    assert list(out['quarterly'].columns) == stats.QUARTERLY_COLUMNS and list(d.columns) == stats.DAILY_COLUMNS


def test_dcf_is_value_per_share_and_its_range_brackets_it():
    days = pd.date_range('2023-01-02 21:00', '2026-05-29 21:00', freq='B', tz='UTC')
    rng = np.random.default_rng(1)
    m = pd.Series(500 * np.cumprod(1 + rng.normal(0, 0.01, len(days))), index=days)
    p = pd.Series(100 * np.cumprod(1 + 1.2 * (m.pct_change().fillna(0)).to_numpy()), index=days)
    out = stats.compute(company(), p, m, pd.Series([4.0], index=[T('2022-12-31')]))
    last = out['daily'].iloc[-1]
    assert last['beta'] == pytest.approx(1.2, abs=0.05)
    assert last['capm_return'] == pytest.approx(0.04 + last['beta'] * stats.ERP)
    assert last['dcf_low_ps'] <= last['dcf_value_ps'] <= last['dcf_high_ps']
    assert last['dcf_upside'] == pytest.approx(last['dcf_value_ps'] / last['price'] - 1)


def test_sue_projects_the_seasonal_quarter_on_a_log_trend():
    # 17 quarters growing 2% a quarter with a seasonal shape, the last one beating its expectation
    shape = [1.0, 0.9, 1.1, 1.4]
    vals = [100 * 1.02 ** i * shape[i % 4] for i in range(17)]
    vals[-1] *= 1.10
    ends = pd.date_range('2021-03-31', periods=17, freq='QE', tz='UTC')
    q = pd.DataFrame({'avail': ends + pd.Timedelta(days=30), 'end': ends, 'value': vals})
    times = pd.DatetimeIndex([ends[-1] + pd.Timedelta(days=31)])
    r = stats.sue(q, stats.EMPTY.copy(), times).iloc[0]
    expected = vals[-5] * 1.02 ** 4
    assert r['earnings_expected_q'] == pytest.approx(expected, rel=0.03)      # the fitted trend is close to 2%
    assert r['unexpected_earnings'] == pytest.approx(vals[-1] - r['earnings_expected_q'])
    assert r['earnings_growth_3y_avg_q'] == pytest.approx(math.exp(np.mean(np.diff(np.log(vals[-13:])))) - 1)
    assert r['unexpected_earnings_std'] > 0 and r['sue'] > 2                 # a 10% beat on a smooth history
    assert r['earnings_q'] == vals[-1]


def test_sue_needs_three_years_of_quarters_and_a_year_before():
    ends = pd.date_range('2023-03-31', periods=10, freq='QE', tz='UTC')
    q = pd.DataFrame({'avail': ends + pd.Timedelta(days=30), 'end': ends, 'value': [10.0] * 10})
    r = stats.sue(q, stats.EMPTY.copy(), pd.DatetimeIndex([ends[-1] + pd.Timedelta(days=31)])).iloc[0]
    assert r['earnings_q'] == 10 and math.isnan(r['sue'])


def richer_company():
    """company() plus diluted EPS (quarters 1, 1, 1, year 5, then 1.5), preferred 20, minority interest 30 and
    short-term investments 40."""
    c = company()
    bal = lambda v: rows(('2025-11-01', '2025-09-30', v), ('2026-02-15', '2025-12-31', v), ('2026-05-01', '2026-03-31', v))  # noqa: E731
    ni = c['NetIncomeLoss']
    c['EarningsPerShareDiluted'] = {'q': ni['q'].assign(value=ni['q']['value'] / 10), 'a': ni['a'].assign(value=5.0)}
    c['PreferredStockValue'], c['MinorityInterest'], c['ShortTermInvestments'] = {'q': bal(20)}, {'q': bal(30)}, {'q': bal(40)}
    return c


def test_eps_and_debt_service_coverage():
    f = stats.fundamentals(richer_company(), pd.DatetimeIndex([T('2026-05-02')])).iloc[0]
    assert f['eps_q'] == pytest.approx(1.5)                            # Q1 2026
    assert f['eps_ltm'] == pytest.approx(1 + 1 + 2 + 1.5)              # Q4 2025 = 5 - 3
    assert f['debt_service_coverage'] == pytest.approx(82.5 / 50)      # EBITDA (EBIT, no D&A) / debt due in a year
    g = stats.fundamentals(company(), pd.DatetimeIndex([T('2026-05-02')])).iloc[0]
    assert g['eps_ltm'] == pytest.approx(55 / 10)                      # no EPS reported: net income / shares


def test_enterprise_value_and_its_multiples():
    days = pd.date_range('2026-01-02 21:00', '2026-05-29 21:00', freq='B', tz='UTC')
    prices = pd.Series(np.linspace(100, 120, len(days)), index=days)
    out = stats.compute(richer_company(), prices, prices * 5, pd.Series([4.0], index=[T('2025-12-31')]))
    a = out['daily'].loc[lambda d: d.index > T('2026-05-02')].iloc[0]
    q = out['quarterly'].iloc[-1]
    ev = a['market_cap'] + 250 + 20 + 30 - 100 - 40
    assert a['enterprise_value'] == pytest.approx(ev)
    assert a['ev_to_ebitda'] == pytest.approx(ev / 82.5) and a['ev_to_ebit'] == pytest.approx(ev / 82.5)
    assert a['ev_to_revenue'] == pytest.approx(ev / 550)
    assert a['ev_to_fcf'] == pytest.approx(ev / q['fcf_ltm'])
    assert a['price_to_ev'] == pytest.approx(a['market_cap'] / ev)
    if not math.isnan(a['dcf_value_ps']):
        assert a['price_to_dcf'] == pytest.approx(a['price'] / a['dcf_value_ps'])
