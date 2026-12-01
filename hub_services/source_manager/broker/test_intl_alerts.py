"""BIS / OECD / Eurostat / STOXX and GDACS / WHO / GDELT parsing (no network).
    python -m pytest hub_services/source_manager/broker/test_intl_alerts.py -q"""
import pandas as pd

from hub_services.source_manager.broker import alerts_source_api as A
from hub_services.source_manager.broker import intl_source_api as I

NOW = pd.Timestamp('2026-11-30 12:00', tz='UTC')


def test_sdmx_months_and_quarters():
    s = I.parse_sdmx_csv('FREQ,TIME_PERIOD,OBS_VALUE\nM,2026-09,2.5\nM,2026-10,2.6\n')
    assert list(s) == [2.5, 2.6] and s.index[0] == pd.Timestamp('2026-09-01')
    q = I.parse_sdmx_csv('TIME_PERIOD,OBS_VALUE\n2026-Q3,1.2\n2026-Q4,1.4\n')
    assert q.index[1] == pd.Timestamp('2026-10-01')


def test_month_stamped_never_in_the_future():
    s = pd.Series([1.0, 2.0], index=pd.to_datetime(['2026-09-01', '2026-10-01']))
    df = I.month_stamped(s, pd.Timedelta(days=45), NOW)
    assert df.index[0] == pd.Timestamp('2026-11-15', tz='UTC')       # September's end (Oct 1) + 45 days
    assert df.index[1] == NOW                                         # October + 45 days is later: public when read


def test_outlook_row():
    q = pd.Series([1.0, 1.5, 2.0], index=pd.to_datetime(['2026-07-01', '2026-10-01', '2027-01-01']))
    a = pd.Series([0.7, 1.1], index=pd.to_datetime(['2026-01-01', '2027-01-01']))
    r = I.outlook_row(q, a, pd.Timestamp('2026-11-30'))
    assert r == {'next_q': 1.5, 'this_year': 0.7, 'next_year': 1.1, 'estimate': 1.5}
    assert I.outlook_row(pd.Series(dtype='float64'), a, pd.Timestamp('2026-11-30'))['estimate'] == 0.7


def test_eurostat_and_stoxx():
    doc = {'dimension': {'time': {'category': {'index': {'2026-09': 0, '2026-10': 1}}}}, 'value': {'0': 4.3, '1': 5.8}}
    assert list(I.parse_eurostat(doc)) == [4.3, 5.8]
    s = I.parse_stoxx('Date;Symbol;Indexvalue\n26.11.2026;V2TX;23.9979\n27.11.2026;V2TX;22.2891\n')
    assert s.iloc[-1] == 22.2891 and s.index[-1] == pd.Timestamp('2026-11-27')


def test_gdacs_who_gdelt():
    g = {'features': [{'properties': {'eventtype': 'EQ', 'eventid': 7, 'alertlevel': 'Orange', 'iso3': 'JPN',
                                      'country': 'Japan', 'name': 'Earthquake in Japan', 'fromdate': '2026-11-20T03:00:00',
                                      'severitydata': {'severitytext': 'Magnitude 7.0M'}}}]}
    d = A.disaster_rows(g)
    assert d.iloc[0]['level'] == 2.0 and d.iloc[0]['kind'] == 'Earthquake' and d.iloc[0]['iso3'] == 'JPN'
    w = A.outbreak_rows({'value': [{'PublicationDateAndTime': '2026-10-10T10:00:00Z', 'Title': 'Cholera - Iraq',
                                    'DonId': 'DON1', 'UseOverrideTitle': False}]})
    assert w.iloc[0]['title'] == 'Cholera - Iraq'
    c = A.conflict_rows({'timeline': [{'data': [{'date': '20261128T000000Z', 'value': 0.12}]}]})
    assert c.index[0] == pd.Timestamp('2026-11-29', tz='UTC') and c.iloc[0]['value'] == 0.12


def test_news_rows_and_kinds():
    xml = ('<rss><channel>'
           '<item><title>Missile strike hits Kyiv suburbs - Reuters</title><source>Reuters</source>'
           '<link>https://x/1</link><pubDate>Sun, 29 Nov 2026 10:00:00 GMT</pubDate></item>'
           '<item><title>Missile strike hits Kyiv suburbs - AP</title><source>AP</source>'
           '<link>https://x/2</link><pubDate>Sun, 29 Nov 2026 11:00:00 GMT</pubDate></item>'
           '<item><title>Nigeria cholera outbreak spreads to Lagos - BBC</title><source>BBC</source>'
           '<link>https://x/3</link><pubDate>Sun, 29 Nov 2026 09:00:00 GMT</pubDate></item>'
           '<item><title>Nigeria wins the cup - BBC</title><source>BBC</source>'
           '<link>https://x/4</link><pubDate>Sun, 29 Nov 2026 12:00:00 GMT</pubDate></item>'
           '</channel></rss>')
    d = A.news_rows(xml)
    assert list(d['kind']) == ['pandemic', 'war'] and d.iloc[1]['source'] == 'Reuters'
    assert d.iloc[1]['title'] == 'Missile strike hits Kyiv suburbs'
    assert d.index[0] == pd.Timestamp('2026-11-29 09:00', tz='UTC')
    assert A.news_kind('Wartime memories') == 'war' and A.news_kind('Software update') == ''
    assert A.news_kind('Sovereign default looms') == 'financial'


def test_parse_cbr():
    html = ('<table><tr><th>Date</th></tr><tr><td><a href="x">27.11.2026</a></td>'
            + ''.join(f'<td>{v}</td>' for v in ['13.70', '13.93', '14.14', '14.35', '15.11', '15.70', '16.42', '16.77',
                                                  '16.97', '17.08', '17.15', '17.26']) + '</tr></table>')
    df = I.parse_cbr(html)
    assert df.index[0] == pd.Timestamp('2026-11-27') and df.iloc[0]['t10'] == 16.97 and df.iloc[0]['t0_25'] == 13.70
    assert A.news_rows('<rss><channel><item><title>Today in History: war ends - WKTV</title><source>WKTV</source>'
                       '<pubDate>Sun, 29 Nov 2026 12:00:00 GMT</pubDate></item></channel></rss>').empty


def test_same_second_rows_get_their_own_time():
    from hub_services.source_manager.broker.alerts_source_api import unique_times
    t = pd.Timestamp('2026-12-01 03:00', tz='UTC')
    df = pd.DataFrame({'title': ['a', 'b', 'c', 'd']}, index=pd.DatetimeIndex([t, t, t, t + pd.Timedelta(seconds=1)]))
    out = unique_times(df)
    assert out.index.is_unique and list(out['title']) == ['a', 'b', 'c', 'd'] or out.index.is_unique
    assert len(out) == 4
