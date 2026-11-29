"""The articles store's rules (no database): what a stored article looks like, and FRED readings as
macro releases.

    python -m pytest hub_services/source_manager/test_articles.py -q
"""
from datetime import datetime, timezone

import pytest

from hub_services.source_manager import articles
from hub_services.source_manager.broker import fred_source_api as fred


def test_clean_tidies_an_article():
    a = articles.clean({'title': ' Acme declares a dividend ', 'url': 'https://x/1', 'published_at': '2026-11-02T21:30:00Z',
                        'symbols': 'acme, ACME,brk.b', 'events': ['dividend', 'dividend', ''], 'body': 'x' * 300_000})
    assert a['key'] == 'https://x/1' and a['title'] == 'Acme declares a dividend' and a['kind'] == 'news'
    assert a['symbols'] == ['ACME', 'BRK.B'] and a['events'] == ['dividend']
    assert a['published_at'] == datetime(2026, 11, 2, 21, 30, tzinfo=timezone.utc) and len(a['body']) == articles.MAX_BODY


@pytest.mark.parametrize('row', [{'url': 'u', 'published_at': '2026-11-02'}, {'title': 't', 'published_at': '2026-11-02'},
                                 {'title': 't', 'url': 'u'}])
def test_clean_rejects_incomplete_articles(row):
    with pytest.raises(ValueError):
        articles.clean(row)


def test_fred_reading_as_a_macro_release():
    a = fred.release_article('CPIAUCSL', {'title': 'Consumer Price Index', 'units_short': 'Index 1982-1984=100', 'frequency_short': 'M'},
                             {'date': '2026-09-01', 'value': '324.368'}, datetime(2026, 10, 16, tzinfo=timezone.utc))
    assert a['key'] == 'fred:CPIAUCSL:2026-09-01' and a['kind'] == 'macro_release' and a['symbols'] == ['CPIAUCSL']
    assert a['title'] == 'Consumer Price Index: 324.4 Index 1982-1984=100 for 2026-09-01'
    assert a['data']['value'] == 324.368
    articles.clean(a)                                                # stores cleanly
