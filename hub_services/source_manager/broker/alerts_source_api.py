"""Crisis news for the global crisis flags: disasters, disease outbreaks and war coverage. No keys.

credentials: none
keys:
  disasters           -> DataFrame [kind, alert, level, iso3, country, name, severity, event_id]
                         GDACS (UN / European Commission Global Disaster Alert and Coordination System) earthquakes
                         and tsunamis, one row per event at its start; level 1 Green, 2 Orange, 3 Red
  outbreaks           -> DataFrame [title, don_id]  WHO Disease Outbreak News, one row per notice at publication;
                         the country is in the title
  conflict {country}  -> DataFrame [value, period]  GDELT DOC 2.0: the day's share (%) of world English-language news
                         coverage that mentions the country together with war terms; stamped after the day ends.
                         GDELT allows one request every 5 seconds; a refusal (HTTP 429) raises and the run retries.
  news {country}      -> DataFrame [title, source, link, kind]  Google News: headlines naming the country (in the
                         title) with crisis terms, one row per headline at publication; kind war, unrest, disaster,
                         pandemic or financial (by the terms in the title). Google News indexes wire services and
                         national papers within minutes, so this is the fastest free text feed of material events.
"""
from __future__ import annotations

import json
import re
import xml.etree.ElementTree as ET
from email.utils import parsedate_to_datetime
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone

import pandas as pd

from hub_services.source_manager.broker.base import KeySpec, SourceConnector, point_in_time
from hub_services.source_manager.broker.http_util import Throttle

GDACS = ('https://www.gdacs.org/gdacsapi/api/events/geteventlist/SEARCH?eventlist=EQ;TS'
         '&fromDate={start}&toDate={end}&alertlevel=Green;Orange;Red')
WHO = ('https://www.who.int/api/news/diseaseoutbreaknews?sf_culture=en'
       '&$orderby=PublicationDateAndTime%20desc&$top={top}')
GDELT = 'https://api.gdeltproject.org/api/v2/doc/doc'
WAR_TERMS = '(war OR airstrike OR airstrikes OR "missile strike" OR invasion OR bombing)'
KIND = {'EQ': 'Earthquake', 'TS': 'Tsunami'}
LEVEL = {'Green': 1, 'Orange': 2, 'Red': 3}
UA = {'User-Agent': 'Mozilla/5.0 (Arcium Data Hub; crisis notes)'}
FIRST_DAYS = 365                     # the first run reads this far back (GDACS, GDELT)
_THROTTLE = {'gdacs': Throttle(1.0), 'who': Throttle(1.0), 'gdelt': Throttle(6.0), 'gnews': Throttle(5.0)}
GNEWS = 'https://news.google.com/rss/search'
# headline terms by kind; the first kind whose terms appear in a title is its kind (word starts, case-insensitive)
NEWS_TERMS = {
    # war comes first: any headline with a war term is war news, whatever else it names (sanctions too)
    'war': ['war', 'invasion', 'invade', 'airstrike', 'air strike', 'missile', 'drone strike', 'drone attack', 'shelling',
            'bombing', 'troops', 'offensive', 'ceasefire', 'cease-fire', 'military', 'warship', 'attack', 'clashes',
            'fighting', 'artillery', 'rocket', 'soldier', 'army', 'navy', 'naval', 'militant', 'rebels', 'frontline',
            'front line', 'battle', 'combat', 'houthi', 'hamas', 'hezbollah', 'nato', 'nuclear', 'weapons', 'sanction',
            'armed conflict', 'hostage'],
    'unrest': ['coup', 'martial law', 'riot', 'insurgen', 'terror', 'assassinat', 'state of emergency', 'mass protest'],
    'disaster': ['earthquake', 'tsunami', 'flood', 'hurricane', 'cyclone', 'typhoon', 'wildfire', 'volcan',
                 'eruption', 'landslide', 'drought'],
    'pandemic': ['outbreak', 'epidemic', 'pandemic', 'cholera', 'ebola', 'mpox', 'bird flu', 'measles', 'virus'],
    'financial': ['default', 'devaluation', 'debt crisis', 'bailout', 'bank run', 'capital controls', 'downgrade',
                  'imf'],
}
NEWS_QUERY = ('war OR invasion OR airstrike OR missile OR shelling OR bombing OR troops OR ceasefire OR coup OR '
              '"martial law" OR riot OR insurgents OR terror OR terrorist OR assassination OR "state of emergency" OR '
              'earthquake OR tsunami OR flood OR floods OR hurricane OR cyclone OR typhoon OR wildfire OR volcano OR '
              'eruption OR landslide OR drought OR outbreak OR epidemic OR pandemic OR cholera OR ebola OR mpox OR '
              '"bird flu" OR measles OR virus OR default OR sanctions OR devaluation OR "debt crisis" OR bailout OR '
              '"bank run" OR "capital controls" OR downgrade OR IMF')
_KIND_RE = [(k, re.compile(r'\b(' + '|'.join(re.escape(w) for w in ws) + ')', re.I)) for k, ws in NEWS_TERMS.items()]
NEWS_COLS = ['title', 'source', 'link', 'kind']
# history and retrospective pieces name wars and disasters without being news of one
NEWS_SKIP = re.compile(r'\b(today in history|this day in history|on this day|anniversary|years ago|remembering|'
                       r'documentary|movie|film|novel|book review|video game)\b', re.I)
TEXT_COLS = ['kind', 'alert', 'iso3', 'country', 'name', 'severity']


def _get(url: str, vendor: str, timeout: float = 60) -> str:
    _THROTTLE[vendor].wait()
    try:
        with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=timeout) as r:
            return r.read().decode('utf-8', 'replace')
    except urllib.error.HTTPError as exc:
        if exc.code == 404:
            return ''
        raise RuntimeError(f'HTTP {exc.code} from {url.split("?")[0]}') from None
    except urllib.error.URLError as exc:
        raise RuntimeError(f'cannot reach {url.split("?")[0]}: {exc.reason}') from None


def disaster_rows(doc: dict) -> pd.DataFrame:
    rows, times = [], []
    for f in (doc or {}).get('features') or []:
        p = f.get('properties') or {}
        when = pd.to_datetime(p.get('fromdate'), utc=True, errors='coerce')
        if pd.isna(when):
            continue
        alert = p.get('alertlevel') or ''
        times.append(when)
        rows.append({'kind': KIND.get(p.get('eventtype'), p.get('eventtype') or ''), 'alert': alert,
                     'level': float(LEVEL.get(alert, 0)), 'iso3': p.get('iso3') or '', 'country': p.get('country') or '',
                     'name': p.get('name') or '', 'severity': (p.get('severitydata') or {}).get('severitytext', ''),
                     'event_id': float(p.get('eventid') or 0)})
    df = pd.DataFrame(rows, index=pd.DatetimeIndex(times, name='available'),
                      columns=TEXT_COLS[:2] + ['level'] + TEXT_COLS[2:] + ['event_id'])
    df = df.sort_index()
    return df[~df.duplicated(subset=['event_id', 'kind'], keep='last')]


def unique_times(df: pd.DataFrame) -> pd.DataFrame:
    """Rows published in the same second (two headlines, two WHO notices) moved apart by a second each, in order, so
    every row has its own time (the store keeps one row per time)."""
    if df.empty or df.index.is_unique:
        return df
    df = df.sort_index(kind='stable')
    bump = df.groupby(level=0).cumcount().to_numpy()
    out = df.copy()
    out.index = pd.DatetimeIndex(df.index + pd.to_timedelta(bump, unit='s'), name=df.index.name)
    return unique_times(out) if not out.index.is_unique else out


def outbreak_rows(doc: dict) -> pd.DataFrame:
    rows, times = [], []
    for v in (doc or {}).get('value') or []:
        when = pd.to_datetime(v.get('PublicationDateAndTime') or v.get('PublicationDate'), utc=True, errors='coerce')
        if pd.isna(when):
            continue
        times.append(when)
        rows.append({'title': v.get('OverrideTitle') if v.get('UseOverrideTitle') else (v.get('Title') or ''),
                     'don_id': v.get('DonId') or ''})
    df = pd.DataFrame(rows, index=pd.DatetimeIndex(times, name='available'), columns=['title', 'don_id'])
    return unique_times(df[~df.duplicated(subset=['don_id', 'title'], keep='first')].sort_index())


def conflict_rows(doc: dict) -> pd.DataFrame:
    tl = (doc or {}).get('timeline') or []
    data = tl[0].get('data') if tl else []
    s = pd.Series({pd.Timestamp(d['date'][:8]): float(d['value']) for d in data or []}, dtype='float64').sort_index()
    if s.empty:
        return pd.DataFrame(columns=['value', 'period'], index=pd.DatetimeIndex([], tz='UTC', name='available'),
                            dtype='float64')
    days = pd.Series(pd.DatetimeIndex(s.index).tz_localize('UTC'))
    return point_in_time(days + pd.Timedelta(days=1), days, pd.DataFrame({'value': s.to_numpy()}))


def news_kind(title: str) -> str:
    for k, rx in _KIND_RE:
        if rx.search(title or ''):
            return k
    return ''


def news_rows(xml: str) -> pd.DataFrame:
    """A Google News RSS answer -> [title, source, link, kind] by publication time; headlines with no crisis term
    (the search also matches the article text) are left out, and a headline is kept once."""
    rows, times = [], []
    try:
        items = ET.fromstring(xml).iter('item') if xml.strip() else []
    except ET.ParseError:
        raise RuntimeError('Google News answered with something other than RSS') from None
    for it in items:
        title = (it.findtext('title') or '').strip()
        source = (it.findtext('source') or '').strip()
        if source and title.endswith(' - ' + source):
            title = title[: -len(source) - 3].strip()
        kind = news_kind(title)
        try:
            when = pd.Timestamp(parsedate_to_datetime(it.findtext('pubDate') or '')).tz_convert('UTC')
        except (TypeError, ValueError):
            continue
        if not kind or not title or NEWS_SKIP.search(title):
            continue
        times.append(when)
        rows.append({'title': title, 'source': source, 'link': (it.findtext('link') or '').strip(), 'kind': kind})
    df = pd.DataFrame(rows, index=pd.DatetimeIndex(times, name='available'), columns=NEWS_COLS).sort_index()
    return unique_times(df[~df['title'].str.lower().duplicated(keep='first')])


class AlertsConnector(SourceConnector):
    connector_type = 'alerts'

    def keys(self) -> dict[str, KeySpec]:
        return {
            'disasters': KeySpec('frame', {}, incremental=True, default_interval=3 * 3600,
                                 description='GDACS earthquakes and tsunamis worldwide with their alert level '
                                             '(Green, Orange, Red) and country.', path='alerts/disasters'),
            'outbreaks': KeySpec('frame', {}, incremental=True, default_interval=6 * 3600,
                                 description='WHO Disease Outbreak News notices (the country is in the title); the first run reads the last 100.',
                                 path='alerts/outbreaks'),
            'conflict': KeySpec('frame', {'country': str}, incremental=True, default_interval=24 * 3600,
                                description="GDELT: the day's share of world news coverage mentioning the country with "
                                            'war terms (war, airstrike, missile strike, invasion, bombing), %.',
                                path='alerts/conflict/{country}'),
            'news': KeySpec('frame', {'country': str}, incremental=True, default_interval=15 * 60,
                            description='Google News crisis headlines naming the country in the title (war, unrest, '
                                        'disaster, pandemic, financial), with source and link; every 15 minutes.',
                            path='alerts/news/{country}'),
        }

    @classmethod
    def growth_per_year(cls, key: str, params: dict) -> float | None:
        return {'disasters': 400.0, 'outbreaks': 60.0, 'news': 3000.0}.get(key, 365.0)

    def fetch(self, key: str, params: dict, since: datetime | None):
        now = datetime.now(timezone.utc)
        if key == 'disasters':
            start = (since - timedelta(days=3)) if since else now - timedelta(days=FIRST_DAYS)
            text = _get(GDACS.format(start=start.date().isoformat(), end=now.date().isoformat()), 'gdacs', 90)
            return disaster_rows(json.loads(text) if text.strip() else {})
        if key == 'outbreaks':
            text = _get(WHO.format(top=60 if since else 100), 'who', 90)
            return outbreak_rows(json.loads(text) if text.strip() else {})
        if key == 'conflict':
            country = str(params['country']).replace('_', ' ')
            span = '12months' if since is None else '1month'
            q = urllib.parse.urlencode({'query': f'{WAR_TERMS} sourcelang:english "{country}"', 'mode': 'timelinevol',
                                        'format': 'json', 'timespan': span})
            text = _get(f'{GDELT}?{q}', 'gdelt', 90)
            if not text.lstrip().startswith('{'):
                raise RuntimeError(f'GDELT refused the request: {text[:80].strip() or "empty answer"}')
            out = conflict_rows(json.loads(text))
            return out[out.index <= pd.Timestamp(now)]          # today's partial day isn't stamped yet
        if key == 'news':
            country = str(params['country']).replace('_', ' ')
            q = urllib.parse.urlencode({'q': f'intitle:"{country}" ({NEWS_QUERY}) when:{"2d" if since else "7d"}',
                                        'hl': 'en-US', 'gl': 'US', 'ceid': 'US:en'})
            out = news_rows(_get(f'{GNEWS}?{q}', 'gnews', 60))
            out = out[out.index <= pd.Timestamp(now)]
            return out[out.index > pd.Timestamp(since)] if since else out
        raise KeyError(f'alerts has no key {key!r}')


def register(registry) -> None:
    registry.register('alerts', AlertsConnector)
