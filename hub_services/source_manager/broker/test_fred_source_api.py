"""FRED connector: first releases where FRED allows them, plain observations for long daily series
(more than 2000 vintages), one retry on a timeout. FRED itself is replaced by canned answers.

    python -m pytest hub_services/source_manager/broker/test_fred_source_api.py -q
"""
import pandas as pd
import pytest

from hub_services.source_manager.broker import fred_source_api as fred

VINTAGE_ERROR = ('HTTP 400 from https://api.stlouisfed.org/fred/series/observations: {"error_code":400,'
                 '"error_message":"Bad Request.  There are 3152 vintage dates in the specified real-time period"}')


@pytest.fixture
def conn():
    c = fred.FredConnector({'api_key': 'test'})
    c.stored = []
    c.article_sink = c.stored.extend          # macro releases go here, not to a database
    c._series_info = lambda sid: {'title': sid}
    return c


def test_first_releases_are_stamped_the_day_after_publication(conn, monkeypatch):
    calls = []

    def fake(url, q, **kw):
        calls.append(q)
        return {'observations': [{'date': '2026-09-01', 'realtime_start': '2026-10-15', 'value': '3.1'},
                                 {'date': '2026-10-01', 'realtime_start': '2026-11-13', 'value': '.'}]}
    monkeypatch.setattr(fred, 'get_json', fake)
    df = conn.fetch('series', {'series_id': 'CPIAUCSL'}, None)
    assert calls[0]['output_type'] == 4                      # initial releases only
    assert list(df['value']) == [3.1]                        # '.' (no value) dropped
    assert df.index[0] == pd.Timestamp('2026-10-16', tz='UTC')


def test_long_daily_series_fall_back_to_plain_observations(conn, monkeypatch):
    calls = []

    def fake(url, q, **kw):
        calls.append(q)
        if q.get('output_type') == 4:
            raise RuntimeError(VINTAGE_ERROR)
        return {'observations': [{'date': '2026-10-29', 'value': '4.01'}, {'date': '2026-10-30', 'value': '4.05'}]}
    monkeypatch.setattr(fred, 'get_json', fake)
    df = conn.fetch('series', {'series_id': 'DGS10'}, None)
    assert 'output_type' not in calls[1]
    assert list(df['value']) == [4.01, 4.05]
    assert df.index[-1] == pd.Timestamp('2026-10-31', tz='UTC')   # never visible before the next day


def test_a_timeout_is_retried_once(conn, monkeypatch):
    n = {'calls': 0}

    def fake(url, q, **kw):
        n['calls'] += 1
        if n['calls'] == 1:
            raise TimeoutError('The read operation timed out')
        return {'observations': [{'date': '2026-10-24', 'realtime_start': '2026-10-29', 'value': '-0.5'}]}
    monkeypatch.setattr(fred, 'get_json', fake)
    assert list(conn.fetch('series', {'series_id': 'NFCI'}, None)['value']) == [-0.5]
    assert n['calls'] == 2


def test_first_releases_that_keep_timing_out_fall_back_with_a_publication_lag(conn, monkeypatch):
    # NFCI is revised back to 1971 every week; FRED can't serve its first releases in time
    conn._series_info = lambda sid: {'title': sid, 'frequency_short': 'W'}

    def fake(url, q, **kw):
        if q.get('output_type') == 4:
            raise TimeoutError('The read operation timed out')
        return {'observations': [{'date': '2026-10-30', 'value': '-0.52'}]}
    monkeypatch.setattr(fred, 'get_json', fake)
    df = conn.fetch('series', {'series_id': 'NFCI'}, None)
    assert list(df['value']) == [-0.52]
    assert df.index[0] == pd.Timestamp('2026-11-05', tz='UTC')    # the week's reading, out the next Wednesday


def test_other_errors_are_not_hidden(conn, monkeypatch):
    def fake(url, q, **kw):
        raise RuntimeError('HTTP 400 from https://api.stlouisfed.org/...: {"error_message":"Bad Request.  The series does not exist."}')
    monkeypatch.setattr(fred, 'get_json', fake)
    with pytest.raises(RuntimeError, match='does not exist'):
        conn.fetch('series', {'series_id': 'NOPE'}, None)


def test_recent_readings_become_macro_releases(conn, monkeypatch):
    now = pd.Timestamp.now(tz='UTC').normalize()
    obs = [{'date': '2020-01-01', 'realtime_start': '2020-02-01', 'value': '1.0'},
           {'date': (now - pd.Timedelta(days=40)).strftime('%Y-%m-%d'), 'realtime_start': (now - pd.Timedelta(days=3)).strftime('%Y-%m-%d'), 'value': '2.5'}]
    monkeypatch.setattr(fred, 'get_json', lambda url, q, **kw: {'observations': obs})
    conn.fetch('series', {'series_id': 'UNRATE'}, None)
    assert [a['key'] for a in conn.stored] == [f"fred:UNRATE:{obs[1]['date']}"]       # only the recent reading
    assert conn.stored[0]['kind'] == 'macro_release'


def test_latest_is_the_current_revised_series_by_observation_date(conn, monkeypatch):
    # the way the Discord hub reads FRED: today's values, no vintages, so year-on-year matches FRED's own charts
    calls = []

    def fake(url, q, **kw):
        calls.append(q)
        return {'observations': [{'date': '2025-10-01', 'value': '700.0'}, {'date': '2026-10-01', 'value': '735.0'},
                                 {'date': '2026-11-01', 'value': '.'}]}
    monkeypatch.setattr(fred, 'get_json', fake)
    df = conn.fetch('latest', {'series_id': 'RSAFS'}, None)
    assert 'output_type' not in calls[0]                       # no first-release vintages
    assert list(df['value']) == [700.0, 735.0]
    assert df.index[-1] == pd.Timestamp('2026-10-01', tz='UTC')
    assert conn.keys()['latest'].revisable and not conn.keys()['series'].revisable


def test_revisions_keep_every_published_value_stamped_when_published(conn, monkeypatch):
    calls = []

    def fake(url, q, **kw):
        calls.append(q)
        # Sep 2026 first published Oct 15 at 745.0, revised Nov 14 to 748.2; Aug 2026 published once
        return {'observations': [{'date': '2026-08-01', 'realtime_start': '2026-09-16', 'value': '739.3'},
                                 {'date': '2026-09-01', 'realtime_start': '2026-10-15', 'value': '745.0'},
                                 {'date': '2026-09-01', 'realtime_start': '2026-11-14', 'value': '748.2'}]}
    monkeypatch.setattr(fred, 'get_json', fake)
    df = conn.fetch('revisions', {'series_id': 'RSAFS'}, None)
    assert calls[0]['output_type'] == 1                        # every value by real-time period
    assert list(df['value']) == [739.3, 745.0, 748.2]
    assert df.index[-1] == pd.Timestamp('2026-11-15', tz='UTC')   # the revision, visible the day after it came out
    sep = pd.Timestamp('2026-09-01', tz='UTC').timestamp()
    assert list(df[df['period'] == sep]['value']) == [745.0, 748.2]
    assert conn.stored == []                                   # revisions don't post macro releases
