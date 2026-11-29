"""Sovereign Debt Ratings Data Hub: sovereign credit ratings and their histories, for every rated country. No key.

credentials: none
key: rating {country, agency} -> DataFrame [value, outlook, period]
     country  the country as Wikipedia's list names it, made path-safe: United_States, China, Germany, ...
     agency   sp (S&P), fitch, moodys, dbrs (DBRS Morningstar), scope (Scope Ratings)
     value    the long-term rating as a score: AAA / Aaa = 21 ... C = 1, default (D, SD, RD) = 0
     outlook  +1 positive, 0 stable or developing, -1 negative (NaN when the page gives none)
     period   the rating action's date (when the agency acted), as the page gives it

Source: the Wikipedia list "List of countries by credit rating" (CC BY-SA), read through the Wikipedia API.
  history  the first run rebuilds each rating's history from the page's past versions: the last version of every
           month since the page began, keeping a row only when the rating, outlook or action date changed
  current  every later run reads today's page
Point-in-time: a row is available from the version (or day) the page first showed it, so a DataCapsule never sees a
rating before the page did; `period` keeps the agency's own action date. The history is as prompt as the page's
editors were. Nothing is filled in: a country missing from a version has no row for it.

countries() lists every (country, agency) on today's page, for creating the recordings in one grid.
"""
from __future__ import annotations

import html as htmlmod
import io
import json
import re
import threading
import time
import urllib.parse
import urllib.request
from datetime import datetime, timezone

import pandas as pd

from hub_services.source_manager.broker.base import KeySpec, SourceConnector, point_in_time

PAGE = 'List_of_countries_by_credit_rating'
API = 'https://en.wikipedia.org/w/api.php'
UA = {'User-Agent': 'ArciumDataHub/1.0 (+https://datahub.arciumsignals.com/about; sovereign debt ratings)'}
AGENCIES = {'sp': 'S&P', 'fitch': 'Fitch', 'moodys': "Moody's", 'dbrs': 'DBRS Morningstar', 'scope': 'Scope Ratings'}
PAUSE = 1.0                                         # seconds between Wikipedia requests

_LETTERS = ['AAA', 'AA+', 'AA', 'AA-', 'A+', 'A', 'A-', 'BBB+', 'BBB', 'BBB-', 'BB+', 'BB', 'BB-', 'B+', 'B', 'B-',
            'CCC+', 'CCC', 'CCC-', 'CC', 'C']
_MOODYS = ['Aaa', 'Aa1', 'Aa2', 'Aa3', 'A1', 'A2', 'A3', 'Baa1', 'Baa2', 'Baa3', 'Ba1', 'Ba2', 'Ba3', 'B1', 'B2', 'B3',
           'Caa1', 'Caa2', 'Caa3', 'Ca', 'C']
LETTER_SCORE = {r: 21 - i for i, r in enumerate(_LETTERS)} | {'D': 0, 'SD': 0, 'RD': 0, 'SD/D': 0}
MOODYS_SCORE = {r: 21 - i for i, r in enumerate(_MOODYS)}


# ── parsing one version of the page (pure: no network) ──────────────────────────────────────────────────────────────

def slug(country: str) -> str:
    return re.sub(r'[^A-Za-z0-9]+', '_', country).strip('_')


def _clean(text) -> str:
    t = re.sub(r'\[[^\]]*\]', '', str(text))                    # footnote marks [1], [a]
    return t.replace('−', '-').replace('–', '-').replace('\xa0', ' ').strip()


def score(agency: str, rating: str) -> float | None:
    r = _clean(rating).split(' ')[0] if agency != 'dbrs' else _clean(rating)
    if agency == 'moodys':
        return MOODYS_SCORE.get(r)
    if agency == 'dbrs':                                        # AA (high) -> AA+, AA (low) -> AA-
        m = re.match(r'^([A-D]{1,3})\s*(?:\((high|low)\))?', r.upper())
        if not m:
            return None
        base, notch = m.group(1), m.group(2)
        r = base + ('+' if notch == 'high' else '-' if notch == 'low' else '')
    return LETTER_SCORE.get(r.upper())


def outlook(text) -> float | None:
    t = _clean(text).lower()
    if not t or t == 'nan':
        return None
    if 'positive' in t:
        return 1.0
    if 'negative' in t:
        return -1.0
    if 'stable' in t or 'developing' in t or 'evolving' in t:
        return 0.0
    return None


def _agency_of_heading(hid: str) -> str | None:
    h = htmlmod.unescape(hid).replace('.26', '&').replace('.27', "'").replace('_', ' ')
    if h.startswith('toc-'):
        return None
    if 'Standard' in h or 'S&P' in h:
        return 'sp'
    if 'Fitch' in h:
        return 'fitch'
    if 'Moody' in h:
        return 'moodys'
    if 'DBRS' in h:
        return 'dbrs'
    if 'Scope' in h:
        return 'scope'
    return None


def parse(html: str) -> dict[tuple[str, str], dict]:
    """{(agency, country slug): {name, value, outlook, date}} from one version of the page. Each agency's first table
    with Country and Rating columns under its section heading is read; unrated or unreadable rows are left out."""
    heads = [(m.start(), _agency_of_heading(m.group(1))) for m in re.finditer(r'\bid="([^"]+)"', html)]
    heads = [(pos, a) for pos, a in heads if a]
    starts = [m.start() for m in re.finditer(r'<table\b', html)]
    try:
        tables = pd.read_html(io.StringIO(html))
    except ValueError:
        return {}
    out: dict[tuple[str, str], dict] = {}
    done: set[str] = set()
    for i, pos in enumerate(starts):
        if i >= len(tables):
            break
        above = [a for p, a in heads if p < pos]
        if not above or above[-1] in done:
            continue
        agency, t = above[-1], tables[i]
        cols = [str(c) for c in t.columns]
        ccol = next((c for c in cols if 'Country' in c or 'Territor' in c), None)
        rcol = next((c for c in cols if c.strip().startswith('Rating')), None)
        if not ccol or not rcol:
            continue
        ocol = next((c for c in cols if 'Outlook' in c), None)
        dcol = next((c for c in cols if c.strip().startswith('Date')), None)
        done.add(agency)
        for _, r in t.iterrows():
            name = _clean(r[ccol])
            v = score(agency, r[rcol])
            if not name or name.lower() == 'nan' or v is None:
                continue
            day = pd.to_datetime(_clean(r[dcol]), errors='coerce', utc=True) if dcol else pd.NaT
            out[(agency, slug(name))] = {'name': name, 'value': float(v),
                                         'outlook': outlook(r[ocol]) if ocol else None,
                                         'date': None if pd.isna(day) else day}
    return out


# ── the Wikipedia API (shared by every recording; one fetch per page version) ──────────────────────────────────────

_lock = threading.Lock()
_versions: dict[int, dict] = {}                                 # revision id -> parsed version
_history: dict = {'at': 0.0, 'list': []}                        # [(timestamp, revid)], one per month
_current: dict = {'at': 0.0, 'parsed': {}, 'when': None}
_last_call = [0.0]


def _get(params: dict) -> dict:
    wait = PAUSE - (time.monotonic() - _last_call[0])
    if wait > 0:
        time.sleep(wait)
    url = f'{API}?{urllib.parse.urlencode({**params, "format": "json", "formatversion": 2, "maxlag": 5})}'
    with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=120) as r:
        body = json.load(r)
    _last_call[0] = time.monotonic()
    if 'error' in body:
        raise RuntimeError(f"Wikipedia API: {body['error'].get('info', body['error'])}")
    return body


def _monthly_versions() -> list[tuple[pd.Timestamp, int]]:
    """The last version of the page in each month since it began (and the newest), oldest first."""
    if _history['list'] and time.monotonic() - _history['at'] < 24 * 3600:
        return _history['list']
    revs, cont = [], {}
    while True:
        body = _get({'action': 'query', 'prop': 'revisions', 'titles': PAGE, 'rvprop': 'ids|timestamp',
                     'rvlimit': 'max', 'rvdir': 'newer', **cont})
        revs += body['query']['pages'][0].get('revisions', [])
        if 'continue' not in body:
            break
        cont = {'rvcontinue': body['continue']['rvcontinue'], 'continue': body['continue']['continue']}
    last_of_month: dict[str, tuple[pd.Timestamp, int]] = {}
    for r in revs:
        ts = pd.Timestamp(r['timestamp'])
        last_of_month[ts.strftime('%Y-%m')] = (ts, int(r['revid']))
    _history.update(at=time.monotonic(), list=sorted(last_of_month.values()))
    return _history['list']


def _version(revid: int) -> dict:
    if revid not in _versions:
        body = _get({'action': 'parse', 'oldid': revid, 'prop': 'text'})
        _versions[revid] = parse(body['parse']['text'])
    return _versions[revid]


def _today() -> tuple[pd.Timestamp, dict]:
    if not _current['parsed'] or time.monotonic() - _current['at'] > 3600:
        body = _get({'action': 'parse', 'page': PAGE, 'prop': 'text'})
        _current.update(at=time.monotonic(), parsed=parse(body['parse']['text']),
                        when=pd.Timestamp(datetime.now(timezone.utc)).floor('s'))
    return _current['when'], _current['parsed']


def countries() -> list[tuple[str, str, str]]:
    """Every (agency, country slug, country name) on today's page."""
    with _lock:
        _, parsed = _today()
    return sorted((a, c, v['name']) for (a, c), v in parsed.items())


# ── the connector ─────────────────────────────────────────────────────────────────────────────────────────────────

def _rows(snapshots: list[tuple[pd.Timestamp, dict]], key: tuple[str, str], changes_only: bool) -> pd.DataFrame:
    seen, avail, period, vals, outs = None, [], [], [], []
    for when, parsed in snapshots:
        e = parsed.get(key)
        if not e:
            continue
        state = (e['value'], e['outlook'], e['date'])
        if changes_only and state == seen:
            continue
        seen = state
        avail.append(when)
        period.append(e['date'] if e['date'] is not None else when)
        vals.append(e['value'])
        outs.append(e['outlook'] if e['outlook'] is not None else float('nan'))
    if not vals:
        return pd.DataFrame(columns=['value', 'outlook', 'period'],
                            index=pd.DatetimeIndex([], tz='UTC', name='available'), dtype='float64')
    return point_in_time(pd.Series(avail), pd.Series(period), pd.DataFrame({'value': vals, 'outlook': outs}))


class SovereignConnector(SourceConnector):
    connector_type = 'sovereign'

    def keys(self) -> dict[str, KeySpec]:
        return {'rating': KeySpec(
            output_kind='frame', params={'country': str, 'agency': str}, incremental=True,
            default_interval=24 * 3600,
            description="A country's sovereign credit rating by one agency (sp, fitch, moodys, dbrs, scope) as a score "
                        '(AAA/Aaa = 21 ... default = 0) with its outlook and action date; the first run rebuilds its '
                        'history from the Wikipedia list\'s past versions.',
            path='sovereign/ratings/{country}/{agency}')}

    @classmethod
    def growth_per_year(cls, key: str, params: dict) -> float | None:
        return 365.0

    def fetch(self, key: str, params: dict, since: datetime | None):
        if key != 'rating':
            raise KeyError(f'sovereign has no key {key!r}')
        agency, country = str(params['agency']).lower(), slug(str(params['country']))
        if agency not in AGENCIES:
            raise KeyError(f'agency must be one of {", ".join(AGENCIES)}')
        with _lock:
            if since is None:                                   # first run: the whole history, then today
                snaps = [(ts, _version(rid)) for ts, rid in _monthly_versions()] + [_today()]
                return _rows(snaps, (agency, country), changes_only=True)
            return _rows([_today()], (agency, country), changes_only=False)


def register(registry) -> None:
    registry.register('sovereign', SovereignConnector)
