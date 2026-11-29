import pandas as pd
import pytest

from hub_contracts import (
    ConformityError, InstrumentRef, Portfolio, Registry, SourceManifest,
    bar_close_times, check_frame, resolve, unwind_orders, user_key,
)


def manifest(key):
    return SourceManifest(source_key=key, domain='levels', id_pattern=r'[A-Z]{3}_[A-Z]{3}',
                          available_at_rule='bar close time (open + interval)')


def frame(times):
    return pd.DataFrame({'time': pd.to_datetime(times), 'close': range(len(times))})


SAMPLE = {'GBP_USD': frame(['2026-01-01 00:10', '2026-01-01 00:20'])}


def make_registry():
    reg = Registry()
    reg.register_source(manifest('hub__oanda_prod'), SAMPLE, 'vault/hub/oanda_prod', 'hub', 'public')
    reg.register_source(manifest('ca__oanda_alt'), SAMPLE, 'vault/ca/oanda_alt', 'ca', 'personal')
    reg.register_broker('ca__acct1', 'ca', 'vault/ca/acct1')
    reg.register_broker('ca__acct2', 'ca', 'vault/ca/acct2')
    reg.register_broker('cb__acct1', 'cb', 'vault/cb/acct1')
    return reg


def test_manifest_requires_available_at_rule():
    with pytest.raises(ConformityError, match='available_at_rule'):
        check_frame(SourceManifest('x', 'macro'), 'DGS10', frame(['2026-01-01']))


def test_unsorted_and_missing_time_rejected():
    m = manifest('hub__x')
    with pytest.raises(ConformityError, match='sorted'):
        check_frame(m, 'EUR_USD', frame(['2026-01-02', '2026-01-01']))
    with pytest.raises(ConformityError, match='no time'):
        check_frame(m, 'EUR_USD', pd.DataFrame({'close': [1.0]}))


def test_event_after_available_is_lookahead():
    m = SourceManifest('fred', 'macro', event_col='period_end', available_at_rule='release time')
    df = pd.DataFrame({'time': pd.to_datetime(['2026-02-01']), 'period_end': pd.to_datetime(['2026-03-01'])})
    with pytest.raises(ConformityError, match='look-ahead'):
        check_frame(m, 'GDP', df)


def test_bar_close_is_open_plus_interval():
    assert bar_close_times(['2026-01-01 00:00'], 600).iloc[0] == pd.Timestamp('2026-01-01 00:10')


def test_resolve_key():
    assert resolve('macro:fred/DGS10') == 'data/macro/fred/DGS10'
    assert resolve('social:x_pro/@fed/1') == 'data/social/x_pro/@fed_1'
    with pytest.raises(KeyError):
        resolve('nonsense:fred/DGS10')


def test_user_keys():
    assert user_key('ca', 'oanda_prod') == 'ca__oanda_prod'
    for owner, name in (('a__b', 'c'), ('ca', 'x__y'), ('Ca', 'x'), ('ca', '')):
        with pytest.raises(ValueError):
            user_key(owner, name)


def test_keys_must_belong_to_registering_user():
    reg = Registry()
    with pytest.raises(ConformityError, match='must be'):
        reg.register_broker('cb__acct1', 'ca', 'vault/x')
    with pytest.raises(ConformityError, match='must be'):
        reg.register_source(manifest('hub__feed'), SAMPLE, 'vault/x', 'ca', 'public')


def test_source_visibility_is_required():
    with pytest.raises(ConformityError, match='visibility'):
        Registry().register_source(manifest('ca__feed'), SAMPLE, 'vault/x', 'ca', None)
    with pytest.raises(ConformityError, match='visibility'):
        Registry().register_source(manifest('ca__feed'), SAMPLE, 'vault/x', 'ca', 'shared')


def test_public_vs_personal_sources():
    reg = make_registry()
    pf_b = Portfolio(reg, 'cb')
    pf_b.add('GBP_USD', 'cb__acct1', 'hub__oanda_prod')              # public: any user
    with pytest.raises(PermissionError, match='personal'):
        pf_b.add('EUR_USD', 'cb__acct1', 'ca__oanda_alt')            # personal to ca
    Portfolio(reg, 'ca').add('GBP_USD', 'ca__acct1', 'ca__oanda_alt')  # owner can


def test_broker_is_personal():
    with pytest.raises(PermissionError, match='another user'):
        Portfolio(make_registry(), 'cb').add('GBP_USD', 'ca__acct1', 'hub__oanda_prod')


def test_same_instrument_two_brokers_are_distinct_refs():
    pf = Portfolio(make_registry(), 'ca')
    a = pf.add('GBP_USD', 'ca__acct1', 'hub__oanda_prod')
    b = pf.add('GBP_USD', 'ca__acct2', 'hub__oanda_prod')
    assert a.key != b.key and a.instrument == b.instrument
    assert a.data_key == 'levels:hub__oanda_prod/GBP_USD.M1'
    assert a.data_key_for('H1') == 'levels:hub__oanda_prod/GBP_USD.H1'
    assert pf.venues('gbp-usd') == [a, b]
    with pytest.raises(ValueError, match='already'):
        pf.add('GBP_USD', 'ca__acct1', 'ca__oanda_alt')


def test_portfolio_requires_broker_and_source():
    pf = Portfolio(make_registry(), 'ca')
    with pytest.raises(ValueError, match='broker specification'):
        pf.add('GBP_USD', None, 'hub__oanda_prod')
    with pytest.raises(ValueError, match='source specification'):
        pf.add('GBP_USD', 'ca__acct1', None)
    with pytest.raises(ValueError, match='not registered'):
        pf.add('GBP_USD', 'ca__ghost', 'hub__oanda_prod')


def test_spread_split_signs_and_residuals():
    pf = Portfolio(make_registry(), 'ca')
    pf.add('EUR_USD', 'ca__acct1', 'hub__oanda_prod')
    pf.add('GBP_USD', 'ca__acct2', 'hub__oanda_prod')
    pf.add('USD_JPY', 'ca__acct1', 'hub__oanda_prod')
    sp = pf.add_spread('s1', [('ca__acct1:EUR_USD', 0.5), ('ca__acct2:GBP_USD', -0.3), ('ca__acct1:USD_JPY', 0.2)])
    assert [(r.key, q) for r, q in sp.split_order(10).orders] == [
        ('ca__acct1:EUR_USD', 5), ('ca__acct2:GBP_USD', -3), ('ca__acct1:USD_JPY', 2)]
    assert [q for _, q in sp.split_order(-10).orders] == [-5, 3, -2]
    odd = sp.split_order(7)          # 3.5, -2.1, 1.4 -> 4, -2, 1
    assert [q for _, q in odd.orders] == [4, -2, 1]
    assert odd.residuals['ca__acct1:EUR_USD'] == pytest.approx(-0.5)


def test_spread_min_size_and_unwind():
    pf = Portfolio(make_registry(), 'ca')
    pf.add('EUR_USD', 'ca__acct1', 'hub__oanda_prod')
    pf.add('GBP_USD', 'ca__acct2', 'hub__oanda_prod')
    sp = pf.add_spread('s2', [('ca__acct1:EUR_USD', 1.0), ('ca__acct2:GBP_USD', -1.0)])
    plan = sp.split_order(1000, min_sizes={'ca__acct2:GBP_USD': 2000})
    assert [r.key for r, _ in plan.orders] == ['ca__acct1:EUR_USD']
    undo = unwind_orders(sp.split_order(1000), ['ca__acct1:EUR_USD'])
    assert [(r.key, q) for r, q in undo] == [('ca__acct1:EUR_USD', -1000)]
    with pytest.raises(ValueError, match='zero'):
        sp.split_order(0.1)


def test_duplicate_keys_refused_and_log_holds_refs_only():
    reg = make_registry()
    with pytest.raises(ConformityError, match='already'):
        reg.register_source(manifest('hub__oanda_prod'), SAMPLE, 'vault/x', 'hub', 'public')
    with pytest.raises(ConformityError, match='already'):
        reg.register_broker('ca__acct1', 'ca', 'vault/z')
    assert all(set(e) == {'kind', 'key', 'owner_id', 'credential_ref', 'at'} for e in reg.credential_log)
