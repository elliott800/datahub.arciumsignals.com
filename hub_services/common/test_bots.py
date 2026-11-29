"""Which bot a job belongs to.    python -m pytest hub_services/common/test_bots.py -q"""
from hub_services.common.bots import KINDS, JOB_BOTS, job_bot


def test_collectors_by_connection():
    assert job_bot('fred', 'series', 'settings')[0] == 'fred-collector'
    assert job_bot('fred', 'revisions', 'settings')[0] == 'fred-collector'
    assert job_bot('oanda_practice', 'orderbook', 'settings')[0] == 'oanda-collector'
    assert job_bot('sec_edgar', 'facts._statements', 'watchlist')[0] == 'edgar-collector'
    assert job_bot('webull_stocks', 'stocks.candles', 'watchlist')[0] == 'webull-collector'


def test_options_trackers():
    assert job_bot('yahoo', 'options.chain', 'tracker:Options')[0] == 'options-eod-collector'
    assert job_bot('yahoo', 'options.chain', 'tracker:Options 4h')[0] == 'yahoo-options-collector'
    assert job_bot('yahoo', 'stocks.valuation', 'watchlist')[0] == 'yahoo-collector'
    assert job_bot('yahoo', 'breadth.above_ma', 'settings')[0] == 'breadth-collector'


def test_processors():
    assert job_bot('datahub', 'stats', 'watchlist')[:2] == ('stats-bot', 'processor')
    assert job_bot('datahub', 'filings.ticks', 'watchlist')[:2] == ('filing-ticks-bot', 'processor')


def test_unknown_connection_gets_its_own_collector():
    assert job_bot('new_source', 'thing', None) == ('new-source-collector', 'collector', 'Recordings from the new_source connection')


def test_every_rule_is_well_formed():
    names = [r[3] for r in JOB_BOTS]
    assert len(names) == len(set(names))
    assert all(r[4] in KINDS and r[5] for r in JOB_BOTS)
