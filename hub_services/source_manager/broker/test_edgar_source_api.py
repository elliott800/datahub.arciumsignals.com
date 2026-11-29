"""SEC EDGAR: the full-statements concept set, and the filings watch (event classification, Form 4
insider trades, incremental runs, same-second filings). The SEC is replaced by canned answers.

    python -m pytest hub_services/source_manager/broker/test_edgar_source_api.py -q
"""
from datetime import datetime, timezone

import pandas as pd
import pytest

from hub_services.source_manager.broker import edgar_source_api as edgar
from hub_services.source_manager import records_store

FORM4 = """<?xml version="1.0"?><ownershipDocument>
<reportingOwner><reportingOwnerId><rptOwnerName>COOK TIMOTHY D</rptOwnerName></reportingOwnerId>
<reportingOwnerRelationship><isDirector>1</isDirector><isOfficer>1</isOfficer><officerTitle>CEO</officerTitle></reportingOwnerRelationship></reportingOwner>
<nonDerivativeTable>
<nonDerivativeTransaction><transactionCoding><transactionCode>S</transactionCode></transactionCoding>
<transactionAmounts><transactionShares><value>1000</value></transactionShares><transactionPricePerShare><value>200.5</value></transactionPricePerShare></transactionAmounts></nonDerivativeTransaction>
<nonDerivativeTransaction><transactionCoding><transactionCode>M</transactionCode></transactionCoding>
<transactionAmounts><transactionShares><value>5000</value></transactionShares><transactionPricePerShare><value>0</value></transactionPricePerShare></transactionAmounts></nonDerivativeTransaction>
<nonDerivativeTransaction><transactionCoding><transactionCode>P</transactionCode></transactionCoding>
<transactionAmounts><transactionShares><value>10</value></transactionShares><transactionPricePerShare><value>100</value></transactionPricePerShare></transactionAmounts></nonDerivativeTransaction>
</nonDerivativeTable></ownershipDocument>"""

RECENT = {'filings': {'recent': {
    'accessionNumber': ['0001-26-000001', '0001-26-000002', '0001-26-000003', '0001-26-000004', '0001-26-000005', '0001-26-000006'],
    'acceptanceDateTime': ['2026-10-30T20:01:00.000Z', '2026-10-30T20:01:00.000Z', '2026-10-29T12:00:00.000Z',
                           '2026-10-28T12:00:00.000Z', '2026-10-27T12:00:00.000Z', '2025-01-02T12:00:00.000Z'],
    'form': ['8-K', '4', 'SC 13G/A', '8-K', '144', '8-K'],
    'items': ['2.02,9.01', '', '', '8.01', '', '8.01'],
    'primaryDocument': ['q3.htm', 'xslF345X05/form4.xml', 'g.htm', 'div.htm', '144.xml', 'old.htm'],
    'primaryDocDescription': ['8-K', '4', 'SC 13G/A', '8-K', '144', '8-K'],
}}}
DOCS = {'q3.htm': '<p>Results for the quarter</p>', 'form4.xml': FORM4,
        'div.htm': '<p>The Board <b>declared a special cash dividend</b> of $1.00 per share.</p>', 'old.htm': '<p>dividend</p>'}


@pytest.fixture
def conn(monkeypatch):
    c = edgar.EdgarConnector({'user_agent': 'Test test@example.com'})
    monkeypatch.setattr(c, '_cik', lambda t: 320193)
    monkeypatch.setattr(edgar, 'get_json', lambda url, **kw: RECENT)
    reads = []

    def get_text(url):
        reads.append(url.rsplit('/', 1)[-1])
        return DOCS[url.rsplit('/', 1)[-1]]
    monkeypatch.setattr(c, '_get_text', get_text)
    c.reads = reads
    c.stored = []
    c.article_sink = c.stored.extend
    return c


def test_statements_expand_to_the_full_set():
    assert len(edgar.STATEMENTS) >= 40
    assert any(s.startswith('Revenues') for s in edgar.STATEMENTS) and 'NetCashProvidedByUsedInOperatingActivities' in edgar.STATEMENTS


@pytest.mark.parametrize('form, items, text, events', [
    ('8-K', '2.02,9.01', '', ['earnings']),
    ('8-K', '2.01', '', ['material_transaction', 'merger_acquisition']),
    ('8-K', '1.01', 'entered into a definitive agreement and plan of merger', ['material_transaction', 'merger_acquisition']),
    ('8-K', '1.01,9.01', 'entered into a credit agreement', ['material_transaction']),
    ('8-K', '2.03', '', ['material_transaction']),
    ('8-K', '9.01', 'definitive agreement', []),                     # M&A words need item 1.01 / 7.01 / 8.01
    ('8-K', '8.01', 'The Board declared a quarterly dividend of $0.26', ['dividend']),
    ('8-K', '8.01', 'a special dividend of $5', ['special_dividend']),
    ('8-K', '8.01', 'a class action lawsuit was filed', ['legal']),
    ('8-K', '1.03', '', ['bankruptcy']),
    ('S-4', '', '', ['merger_acquisition']), ('SC TO-T', '', '', ['merger_acquisition']),
    ('SC 13D', '', '', ['large_holder']), ('SCHEDULE 13G/A', '', '', ['large_holder']),
    ('10-Q', '', '', ['report']), ('144', '', '', ['insider_sale_notice']), ('424B2', '', '', []),
])
def test_classify(form, items, text, events):
    assert edgar.classify(form, items, text) == events


def test_form4_buys_and_sells():
    f = edgar.parse_form4(FORM4)
    assert f['insider'] == 'COOK TIMOTHY D' and f['role'] == 'director, officer (CEO)'
    assert (f['sell_shares'], f['sell_value']) == (1000, 200500)
    assert (f['buy_shares'], f['buy_value']) == (10, 1000)          # code M (option exercise) is not a buy


def test_filings_first_run(conn):
    df = conn.fetch('filings', {'ticker': 'AAPL', 'backfill_days': 3650}, None)
    assert len(df) == 6 and df.index.is_unique and df.index.tz is not None
    by_form = {r['form']: r for _, r in df.iterrows()}
    assert by_form['4']['events'] == 'insider_buy,insider_sell' and by_form['4']['sell_value'] == 200500
    assert 'special_dividend' in df[df['items'] == '8.01']['events'].iloc[-1]
    assert by_form['SC 13G/A']['events'] == 'large_holder' and by_form['144']['events'] == 'insider_sale_notice'
    assert df['url'].iloc[0].startswith('https://www.sec.gov/Archives/edgar/data/320193/000126000006/')
    records_store.normalize(df, 'frame')                             # stores cleanly (NaN -> null)


def test_old_filings_are_listed_without_reading_their_documents(conn):
    conn.fetch('filings', {'ticker': 'AAPL', 'backfill_days': 30}, None)
    assert 'old.htm' not in conn.reads


def test_incremental_runs_only_take_new_filings(conn):
    df = conn.fetch('filings', {'ticker': 'AAPL'}, datetime(2026, 10, 29, 13, tzinfo=timezone.utc))
    assert sorted(df['form']) == ['4', '8-K']                        # only the two filings after `since`
    assert df.index[0] != df.index[1]                                 # same second, still distinct


# ── press releases and the market-wide latest-filings scan ──
def test_exhibit_and_primary_documents():
    names = ['0001-index.htm', 'aapl-20261030.htm', 'aapl-ex10_1.htm', 'aapl-ex99_1.htm', 'ex99-2.htm', 'R1.htm']
    assert edgar.exhibit_99(names) == 'aapl-ex99_1.htm'
    assert edgar.primary_doc(names) == 'aapl-20261030.htm'
    assert edgar.primary_doc(['d12345d8k.htm', 'd12345dex991.htm']) == 'd12345d8k.htm'
    assert edgar.exhibit_99(['d12345d8k.htm', 'd12345dex991.htm']) == 'd12345dex991.htm'
    assert edgar.exhibit_99(['q3.htm']) is None


def test_headline():
    text = 'Exhibit 99.1 FOR IMMEDIATE RELEASE Acme Corp Declares Quarterly Dividend of $0.25 per Share. CUPERTINO ...'
    assert edgar.headline(text, 'fallback').startswith('Acme Corp Declares Quarterly Dividend')
    assert edgar.headline('nothing here', 'fallback') == 'fallback'


ATOM = """<?xml version="1.0"?><feed>
<entry><title>8-K - Acme &amp; Co (0000320193) (Filer)</title>
<link rel="alternate" type="text/html" href="https://www.sec.gov/Archives/edgar/data/320193/000032019326000010/0000320193-26-000010-index.htm"/>
<summary type="html"> &lt;b&gt;Filed:&lt;/b&gt; 2026-11-02 Item 1.01: Entry into a Material Definitive Agreement Item 9.01: Financial Statements</summary>
<updated>2026-11-02T16:30:12-05:00</updated></entry>
<entry><title>bad entry</title></entry>
</feed>"""


def test_parse_latest():
    (f,) = edgar.parse_latest(ATOM)
    assert (f['form'], f['company'], f['cik'], f['acc'], f['items']) == ('8-K', 'Acme & Co', 320193, '000032019326000010', '1.01,9.01')
    assert f['accepted'] == pd.Timestamp('2026-11-02T21:30:12Z')


def test_latest_scan_classifies_and_stores_the_press_release(monkeypatch):
    c = edgar.EdgarConnector({'user_agent': 'Test test@example.com'})
    c.stored = []
    c.article_sink = c.stored.extend
    monkeypatch.setattr(c, '_tickers_of', lambda cik: ['ACME'])
    monkeypatch.setattr(edgar, 'get_json', lambda url, **kw: {'directory': {'item': [{'name': 'acme8k.htm'}, {'name': 'acme-ex99_1.htm'}]}})
    docs = {'acme8k.htm': '<p>Item 1.01 Entry into a Material Definitive Agreement</p>',
            'acme-ex99_1.htm': '<p>Acme Co Announces Agreement to Acquire Widget Inc for $2 billion. The Board also declared a quarterly dividend of $0.10.</p>'}
    monkeypatch.setattr(c, '_get_text', lambda url: ATOM if 'getcurrent' in url else docs[url.rsplit('/', 1)[-1]])
    df = c.fetch('latest', {'forms': ['8-K']}, None)
    assert len(df) == 1 and df['tickers'].iloc[0] == 'ACME'
    assert set(df['events'].iloc[0].split(',')) == {'material_transaction', 'merger_acquisition', 'dividend'}
    (a,) = c.stored
    assert a['kind'] == 'press_release' and a['symbols'] == ['ACME'] and a['title'].startswith('Acme Co Announces Agreement')
    assert a['key'] == 'sec:000032019326000010:acme-ex99_1.htm' and 'dividend' in a['events']
    assert c.fetch('latest', {'forms': ['8-K']}, datetime(2026, 11, 3, tzinfo=timezone.utc)).empty   # nothing newer


def test_reports_one_dated_text_series_per_report_type(conn):
    parts = conn.fetch('reports', {'ticker': 'AAPL'}, None)
    assert set(parts) == {'8-K', '4', 'SC_13G_A', '144'}
    assert set(parts['SC_13G_A']['form']) == {'SC 13G/A'}      # the SEC's spelling stays in the rows
    k8 = parts['8-K']
    assert len(k8) == 3
    assert any('special cash dividend' in t for t in k8['text'])
    assert all(t == '' for t in parts['4']['text'])            # ownership forms carry no text
    assert all(t == '' for t in parts['144']['text'])


def test_report_text_never_holds_nul_and_pdfs_are_linked_not_read():
    from hub_services.source_manager.broker.edgar_source_api import _readable, _text
    assert '\x00' not in _text('<p>a\x00b</p>')
    assert _readable('aapl-10k.htm') and _readable('x.TXT') and not _readable('letter.pdf') and not _readable('')


def test_reports_nothing_new_is_an_empty_result(conn):
    from hub_services.source_manager import records_store, capsule_check
    out = conn.fetch_data('reports', {'ticker': 'AAPL'}, datetime(2030, 1, 1, tzinfo=timezone.utc), 'data/reports/AAPL')
    assert out == {}
    assert records_store.normalize(out, 'frames') == []
    capsule_check.check(out, 'data/reports/AAPL')


def test_reports_incremental_only_new(conn):
    parts = conn.fetch('reports', {'ticker': 'AAPL'}, datetime(2026, 10, 29, 13, tzinfo=timezone.utc))
    assert set(parts) == {'8-K', '4'}
    assert len(parts['8-K']) == 1


def test_offering_documents_are_listed_not_read(conn, monkeypatch):
    rec = {k: list(v) for k, v in RECENT['filings']['recent'].items()}
    for k, v in {'accessionNumber': ['0001-26-000007', '0001-26-000008'],
                 'acceptanceDateTime': ['2026-10-26T12:00:00.000Z', '2026-10-25T12:00:00.000Z'],
                 'form': ['424B2', 'FWP'], 'items': ['', ''], 'primaryDocument': ['note.htm', 'fwp.htm'],
                 'primaryDocDescription': ['PRICING SUPPLEMENT', 'FWP']}.items():
        rec[k] += v
    monkeypatch.setattr(edgar, 'get_json', lambda url, **kw: {'filings': {'recent': rec}})
    parts = conn.fetch('reports', {'ticker': 'JPM'}, None)
    assert list(parts['424B2']['text']) == [''] and list(parts['FWP']['text']) == ['']
    assert parts['424B2']['url'].iloc[0].endswith('note.htm')
    assert 'note.htm' not in conn.reads and 'fwp.htm' not in conn.reads
    assert len(parts['8-K']) == 3                               # the rest is read as before
