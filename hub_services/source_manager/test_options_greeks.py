"""Greeks against a textbook case (Hull, Options, Futures and Other Derivatives: S 49, K 50, r 5%, T 20 weeks, sigma 20%)
and the identities between calls and puts.    python -m pytest hub_services/source_manager/test_options_greeks.py -q"""
import math
from datetime import date, datetime, timezone

import pytest

from hub_services.source_manager.options_greeks import bsm, greeks_for, rate_for, years_to_expiry

T = 0.3846


def test_hull_call():
    delta, gamma, vega, theta = bsm(49, 50, T, 0.05, 0.0, 0.20, call=True)
    assert delta == pytest.approx(0.522, abs=0.001)
    assert gamma == pytest.approx(0.066, abs=0.001)
    assert vega == pytest.approx(0.121, abs=0.001)           # 12.1 per 100% of volatility -> per point
    assert theta * 365 == pytest.approx(-4.31, abs=0.01)      # per year, as the book gives it


def test_put_call_identities_with_dividends():
    c = bsm(100, 105, 0.5, 0.04, 0.02, 0.3, call=True)
    p = bsm(100, 105, 0.5, 0.04, 0.02, 0.3, call=False)
    assert c[0] - p[0] == pytest.approx(math.exp(-0.02 * 0.5))   # delta_c - delta_p = e^-qT
    assert c[1] == pytest.approx(p[1]) and c[2] == pytest.approx(p[2])   # same gamma and vega


def test_unpriceable_inputs():
    assert bsm(100, 100, 0.0, 0.04, 0, 0.3, True) is None         # expired
    assert bsm(100, 100, 0.5, 0.04, 0, 0.00001, True) is None     # a stale quote's iv
    assert bsm(0, 100, 0.5, 0.04, 0, 0.3, True) is None


def test_far_out_of_the_money_is_storable():
    g = bsm(100, 400, 0.02, 0.04, 0, 0.2, call=True)          # gamma ~1e-300: kept as 0, not an underflow
    assert g is not None and all(x == 0 or abs(x) >= 1e-30 for x in g)


def test_rate_curve():
    curve = [(0.25, 0.045), (2.0, 0.040), (10.0, 0.042)]
    assert rate_for(curve, 0.1) == 0.045 and rate_for(curve, 30) == 0.042
    assert rate_for(curve, 1.125) == pytest.approx(0.0425)
    assert rate_for([], 1.0) == 0.0


def test_rows_get_greeks():
    ts = datetime(2026, 11, 27, 18, 15, tzinfo=timezone.utc)
    exp = date(2026, 12, 18)
    # 13:15 New York on Nov 27 to 16:00 New York on Dec 18: 21 days 2 h 45 min
    assert years_to_expiry(ts, exp) == pytest.approx((21 * 86400 + 2 * 3600 + 45 * 60) / (365 * 86400))
    rows = [(ts, exp, 'C', 100.0, 3.1, 3.0, 3.2, 10.0, 100.0, 0.25, 101.0),
            (ts, exp, 'P', 100.0, 2.0, 1.9, 2.1, 5.0, 80.0, None, 101.0)]
    out = greeks_for(rows, [(0.25, 0.045)], 0.0)
    assert len(out[0]) == 15 and 0.5 < out[0][11] < 0.7 and out[0][14] < 0
    assert out[1][11:] == (None, None, None, None)
