"""SEC EDGAR company facts (XBRL) — reported fundamentals for US filers. No key,
but the SEC requires a User-Agent naming you and a contact email, and allows
10 requests/second. https://www.sec.gov/os/accessing-edgar-data

credentials: {"user_agent": "Your Name you@example.com"}
key: facts {ticker, concepts: [..]} -> one DataFrame [value, period] per concept part:
     "<Concept>"        quarterly values (point-in-time balances, or ~3-month durations)
     "<Concept>.annual" fiscal-year values (~12-month durations)
A concept may list alternatives, "Revenues|RevenueFromContractWithCustomerExcludingAssessedTax":
the first tag the company reports is used and stored under the first name.

Point-in-time: for each period the value from the FIRST filing that reported it
is kept (later restatements are ignored), and the row is stamped the day after
that filing date — a backtest sees a number only once it was filed. `period` is
the period end (epoch s). Each company's facts file is 1-10 MB; only the
requested concepts are stored (a few KB). concepts ["@statements"] asks for the full set of
statements in STATEMENTS (income, balance sheet, cash flow, per share, dividends).

key: filings {ticker} -> one row per filing, indexed by its EDGAR acceptance time, kept
     incrementally: form, items, events, title, url; a Form 4 adds who traded and the buys and
     sells (shares, value). `events` classifies each filing:
       material_transaction 8-K 1.01 / 1.02 (material agreement entered or ended), 2.01 (acquisition
                           or disposal completed), 2.03 / 2.04 (financial obligation created or triggered)
       merger_acquisition  8-K 2.01 / 5.01; 8-K 1.01, 7.01 or 8.01 that mention a merger or
                           acquisition; S-4, 425, merger proxies, tender offers
       earnings            8-K 2.02 (quarterly and annual reports are 'report')
       dividend, special_dividend, legal   from the 8-K's own text
       bankruptcy          8-K 1.03
       insider_buy, insider_sell           Form 4 open-market purchases (P) and sales (S)
       insider_sale_notice                 Form 144 (an insider plans to sell)
       large_holder        13D / 13G (5%+ owners)
     8-K text and Form 4 XML are read for filings in the last `backfill_days` (default 180)
     on the first run, then for everything new.

key: reports {ticker} -> frames, one part per report type ("10-K", "10-Q", "8-K", "DEF 14A", "10-K/A" ...):
     each a dated text series, one row per filing indexed by its acceptance time, with form, filed,
     period (the report date), title, url and text (the main document as plain text, at most
     REPORT_TEXT_MAX characters). The first run collects the company's whole filing history (the
     submissions file and its older pages); later runs only what is new. Ownership forms (3, 4, 5,
     144) carry no text: their trades are in `filings`.
"""
from __future__ import annotations

import threading
import time
import re
import xml.etree.ElementTree as ET
from datetime import datetime, timedelta, timezone

import pandas as pd

from hub_services.source_manager.broker.base import KeySpec, SourceConnector, point_in_time
from hub_services.source_manager.broker.http_util import Throttle, get_json

TICKERS_URL = 'https://www.sec.gov/files/company_tickers.json'
SUBMISSIONS_URL = 'https://data.sec.gov/submissions/CIK{cik:010d}.json'
ARCHIVE_URL = 'https://www.sec.gov/Archives/edgar/data/{cik}/{acc}/{doc}'
INDEX_URL = 'https://www.sec.gov/Archives/edgar/data/{cik}/{acc}/index.json'
LATEST_URL = 'https://www.sec.gov/cgi-bin/browse-edgar?action=getcurrent&type={form}&owner=include&count=100&output=atom'
FACTS_URL = 'https://data.sec.gov/api/xbrl/companyfacts/CIK{cik:010d}.json'
SUBMISSIONS_PAGE_URL = 'https://data.sec.gov/submissions/{name}'
REPORT_TEXT_MAX = 1_000_000                   # characters of a report's text kept (a 10-K is ~300k)
NO_TEXT_FORMS = {'3', '3/A', '4', '4/A', '5', '5/A', '144', '144/A'}
# Offering documents (424B prospectus and pricing supplements, free writing prospectuses) are listed with their link but
# not read: a bank files tens of thousands (structured notes), and reading them all kept JPM's and GS's first runs
# going for hours, holding every text in memory until the process hit its memory limit and started over.
OFFERING_PREFIXES = ('424', 'FWP')
_THROTTLE = Throttle(0.15)                    # < 10 requests/second
_UNITS = ('USD', 'USD/shares', 'shares', 'pure')
_NAMESPACES = ('us-gaap', 'dei', 'ifrs-full')

# The full statements: "@statements" in a facts hook's concepts expands to these.
STATEMENTS = [
    # income statement
    'Revenues|RevenueFromContractWithCustomerExcludingAssessedTax|SalesRevenueNet', 'CostOfRevenue|CostOfGoodsAndServicesSold',
    'GrossProfit', 'ResearchAndDevelopmentExpense', 'SellingGeneralAndAdministrativeExpense', 'OperatingExpenses',
    'OperatingIncomeLoss', 'InterestExpense', 'IncomeTaxExpenseBenefit', 'NetIncomeLoss', 'EarningsPerShareBasic',
    'EarningsPerShareDiluted', 'WeightedAverageNumberOfDilutedSharesOutstanding',
    'DepreciationDepletionAndAmortization|DepreciationAmortizationAndOther|DepreciationAndAmortization|DepreciationAmortizationAndAccretionNet|Depreciation',
    # balance sheet
    'Assets', 'AssetsCurrent', 'CashAndCashEquivalentsAtCarryingValue', 'ShortTermInvestments|MarketableSecuritiesCurrent',
    'AccountsReceivableNetCurrent', 'InventoryNet', 'PropertyPlantAndEquipmentNet', 'Goodwill',
    'IntangibleAssetsNetExcludingGoodwill', 'Liabilities', 'LiabilitiesCurrent', 'AccountsPayableCurrent',
    'LongTermDebt|LongTermDebtNoncurrent', 'LongTermDebtCurrent|DebtCurrent', 'StockholdersEquity',
    'RetainedEarningsAccumulatedDeficit', 'CommonStockSharesOutstanding',
    'PreferredStockValue', 'MinorityInterest',   # for enterprise value
    # cash flow
    'NetCashProvidedByUsedInOperatingActivities', 'NetCashProvidedByUsedInInvestingActivities',
    'NetCashProvidedByUsedInFinancingActivities', 'PaymentsToAcquirePropertyPlantAndEquipment',
    'PaymentsForRepurchaseOfCommonStock', 'PaymentsOfDividends|PaymentsOfDividendsCommonStock', 'ShareBasedCompensation',
    # per share and shares
    'CommonStockDividendsPerShareDeclared', 'EntityCommonStockSharesOutstanding',
    'EntityPublicFloat',   # the 10-K cover's float in dollars, as of the end of the second fiscal quarter
]

# 8-K items for material transactions: a material agreement entered (1.01) or ended (1.02), an
# acquisition or disposal of assets completed (2.01), a direct financial obligation created (2.03)
# or accelerated (2.04)
_MATERIAL_ITEMS = {'1.01', '1.02', '2.01', '2.03', '2.04'}
# the forms the market-wide scan (key 'latest') watches by default
LATEST_FORMS = ['8-K', '425', 'S-4', 'DEFM14A', 'SC TO-T', 'SC 14D9', 'SC 13D']
_MNA_FORMS = {'S-4', 'S-4/A', '425', 'DEFM14A', 'PREM14A', 'DEFM14C', 'SC TO-T', 'SC TO-T/A', 'SC TO-I', 'SC 14D9', 'SC 14D9/A'}
_HOLDER_FORMS = ('SC 13D', 'SC 13G', 'SCHEDULE 13D', 'SCHEDULE 13G')
_REPORT_FORMS = {'10-K', '10-Q', '10-K/A', '10-Q/A', '20-F', '40-F'}
_WORDS = {
    'special_dividend': re.compile(r'special\s+(cash\s+)?dividend', re.I),
    'dividend': re.compile(r'(declar\w*\s+(a\s+)?((regular|quarterly|cash|monthly)\s+)*dividend|dividend\s+of\s+\$)', re.I),
    'legal': re.compile(r'(lawsuit|litigation|class action|settlement agreement|subpoena|indictment|complaint was filed|'
                        r'department of justice)', re.I),
    'merger_acquisition': re.compile(r'(merger|acquisition of|to acquire|definitive agreement|tender offer|business combination)', re.I),
}


def classify(form: str, items: str, text: str = '') -> list[str]:
    """Event types of one filing (see the module docstring)."""
    form = (form or '').upper()
    its = {i.strip() for i in (items or '').split(',') if i.strip()}
    ev: list[str] = []
    if form.startswith('8-K'):
        if its & _MATERIAL_ITEMS:
            ev.append('material_transaction')
        if its & {'2.01', '5.01'}:
            ev.append('merger_acquisition')
        if '2.02' in its:
            ev.append('earnings')
        if '1.03' in its:
            ev.append('bankruptcy')
        if text:
            if _WORDS['special_dividend'].search(text):
                ev.append('special_dividend')
            elif _WORDS['dividend'].search(text):
                ev.append('dividend')
            if _WORDS['legal'].search(text):
                ev.append('legal')
            if ('merger_acquisition' not in ev and its & {'1.01', '7.01', '8.01'}
                    and _WORDS['merger_acquisition'].search(text)):
                ev.append('merger_acquisition')
    elif form in _MNA_FORMS:
        ev.append('merger_acquisition')
    elif form.startswith(_HOLDER_FORMS):
        ev.append('large_holder')
    elif form in _REPORT_FORMS:
        ev.append('report')
    elif form in ('144', '144/A'):
        ev.append('insider_sale_notice')     # an insider's notice of a planned sale
    return ev


def _text(html: str) -> str:
    return re.sub(r'\s+', ' ', re.sub(r'<[^>]+>', ' ', (html or '').replace('\x00', ' ')))


TEXT_DOCS = ('.htm', '.html', '.txt', '.xml')     # a report's text is read only from these


def _readable(doc: str) -> bool:
    return doc.lower().endswith(TEXT_DOCS)


_EX99 = re.compile(r'(^|[_\-.\d])(d?ex|exhibit)[_\-]?99', re.I)
_ANNOUNCES = re.compile(r'\b(announces?|reports?|declares?|completes?|enters?|agrees?|acquires?|names?|appoints?|'
                        r'launches|prices|files|receives?|settles?)\b', re.I)
_RELEASE_PREFIX = re.compile(r'^.*?(for immediate release|exhibit 99\.\d+)\s*', re.I)


_EXHIBIT = re.compile(r'(^|[_\-.\d])(d?ex|exhibit)[_\-]?\d', re.I)


def primary_doc(names: list[str]) -> str | None:
    """A filing's main document among its files: an .htm that isn't an exhibit or the index,
    preferring one named for the form (…8k.htm) (pure, tested)."""
    docs = [n for n in names if n.lower().endswith(('.htm', '.html')) and not _EXHIBIT.search(n) and 'index' not in n.lower()]
    return next((n for n in docs if re.search(r'8-?k', n, re.I)), docs[0] if docs else None)


def exhibit_99(names: list[str]) -> str | None:
    """The press release among a filing's documents: the first exhibit 99.x (pure, tested)."""
    docs = sorted(n for n in names if _EX99.search(n) and n.lower().endswith(('.htm', '.html', '.txt')))
    return docs[0] if docs else None


def headline(text: str, fallback: str) -> str:
    """A press release's headline: its first announcing sentence, else the fallback (pure, tested)."""
    head = text[:5000]
    while (m := _RELEASE_PREFIX.match(head)) and m.end():      # drop "Exhibit 99.1 ... FOR IMMEDIATE RELEASE"
        head = head[m.end():]
    for sentence in re.split(r'(?<=[.!?])\s+', head):
        if _ANNOUNCES.search(sentence) and len(sentence) >= 15:
            return re.sub(r'\s+', ' ', sentence).strip().rstrip('.')[:300]
    return fallback


def parse_form4(xml: str) -> dict:
    """Who traded and the open-market buys (P) and sells (S) in one Form 4."""
    root = ET.fromstring(xml)

    def t(node, path):
        el = node.find(path) if node is not None else None
        return (el.text or '').strip() if el is not None and el.text else ''

    owner = root.find('reportingOwner')
    rel = owner.find('reportingOwnerRelationship') if owner is not None else None
    roles = [r for r, k in (('director', 'isDirector'), ('officer', 'isOfficer'), ('10% owner', 'isTenPercentOwner'))
             if t(rel, k) in ('1', 'true')]
    title = t(rel, 'officerTitle')
    out = {'insider': t(owner, 'reportingOwnerId/rptOwnerName'),
           'role': ', '.join(roles) + (f' ({title})' if title else ''),
           'buy_shares': 0.0, 'buy_value': 0.0, 'sell_shares': 0.0, 'sell_value': 0.0}
    for tx in root.iter('nonDerivativeTransaction'):
        code = t(tx, 'transactionCoding/transactionCode')
        if code not in ('P', 'S'):
            continue
        sh = float(t(tx, 'transactionAmounts/transactionShares/value') or 0)
        px = float(t(tx, 'transactionAmounts/transactionPricePerShare/value') or 0)
        side = 'buy' if code == 'P' else 'sell'
        out[f'{side}_shares'] += sh
        out[f'{side}_value'] += sh * px
    return out


_ENTRY = re.compile(r'<entry>(.*?)</entry>', re.S)


def parse_latest(atom: str) -> list[dict]:
    """EDGAR's latest-filings Atom feed -> one dict per filing: form, company, cik, acc, index_url,
    accepted (UTC Timestamp), items (pure, tested)."""
    out = []
    for e in _ENTRY.findall(atom or ''):
        title = re.search(r'<title>(.*?)</title>', e, re.S)
        link = re.search(r'<link[^>]*href="([^"]+)"', e)
        updated = re.search(r'<updated>(.*?)</updated>', e)
        m = re.match(r'\s*(.+?)\s+-\s+(.+?)\s+\((\d{4,10})\)', title.group(1) if title else '')
        acc = re.search(r'/(\d{10}-\d{2}-\d{6})-index', link.group(1) if link else '')
        if not (m and acc and updated):
            continue
        summary = re.search(r'<summary[^>]*>(.*?)</summary>', e, re.S)
        items = sorted(set(re.findall(r'Item\s+(\d\.\d\d)', summary.group(1) if summary else '')))
        out.append({'form': m.group(1).strip(), 'company': re.sub(r'&amp;', '&', m.group(2)).strip(), 'cik': int(m.group(3)),
                    'acc': acc.group(1).replace('-', ''), 'index_url': link.group(1),
                    'accepted': pd.Timestamp(updated.group(1).strip()).tz_convert('UTC'), 'items': ','.join(items)})
    return out


def _days(p: dict) -> int | None:
    if not p.get('start'):
        return None
    return (pd.Timestamp(p['end']) - pd.Timestamp(p['start'])).days


def _is_quarterly(p: dict) -> bool:
    d = _days(p)
    return d is None or 80 <= d <= 100          # balance (instant) or ~3-month flow


def _is_annual(p: dict) -> bool:
    d = _days(p)
    return d is not None and 350 <= d <= 380


class EdgarConnector(SourceConnector):
    connector_type = 'edgar'
    _ciks: dict[str, int] = {}
    _ciks_at = 0.0
    _ciks_lock = threading.Lock()

    def __init__(self, credentials: dict) -> None:
        super().__init__(credentials)
        ua = str(self.credentials.get('user_agent') or '').strip()
        if not ua:
            raise ValueError('edgar credentials need user_agent ("Name email") — the SEC requires it')
        self._headers = {'User-Agent': ua, 'Accept-Encoding': 'identity'}
        # press releases go to the articles store (wh_articles); tests swap in a list's append
        self._articles: list[dict] = []
        self.article_sink = None

    def _flush_articles(self) -> None:
        rows, self._articles = self._articles, []
        if not rows:
            return
        sink = self.article_sink
        if sink is None:
            from hub_services.source_manager import articles
            sink = articles.add
        try:
            sink(rows)
        except Exception as exc:              # the filings still record when the store can't
            print(f'edgar: {len(rows)} press release(s) not stored: {type(exc).__name__}: {exc}')

    def _index(self, cik: int, acc: str) -> list[str]:
        idx = get_json(INDEX_URL.format(cik=cik, acc=acc), headers=self._headers, timeout=60, throttle=_THROTTLE)
        return [d.get('name', '') for d in idx.get('directory', {}).get('item', [])]

    def _read_8k(self, cik: int, acc: str, url: str, names: list[str] | None = None) -> dict:
        """An 8-K's own text plus its press release (exhibit 99.x), both used to classify it."""
        text = _text(self._get_text(url))[:200_000]
        out = {'text': text}
        try:
            doc = exhibit_99(names if names is not None else self._index(cik, acc))
            if doc:
                press_url = ARCHIVE_URL.format(cik=cik, acc=acc, doc=doc)
                press = _text(self._get_text(press_url))[:200_000]
                out.update(press_url=press_url, press=press, text=(text + ' ' + press)[:400_000])
        except Exception:                     # no index or exhibit: the 8-K's text alone
            pass
        return out

    @staticmethod
    def _press_article(symbols: list[str], who: str, acc: str, accepted, release: dict, events: list[str], title: str) -> dict:
        body = release.get('press') or ''
        return {'key': f"sec:{acc}:{release['press_url'].rsplit('/', 1)[-1]}", 'published_at': accepted.to_pydatetime(),
                'source': 'sec_edgar', 'kind': 'press_release', 'url': release['press_url'],
                'title': headline(body, f'{who}: {title or "8-K press release"}'), 'symbols': symbols,
                'events': events, 'summary': body[:600], 'body': body}

    def _tickers_of(self, cik: int) -> list[str]:
        self._cik_map()
        return sorted(t for t, c in type(self)._ciks.items() if c == cik)

    def _latest(self, forms: list[str], since: datetime | None) -> pd.DataFrame:
        """New filings market-wide (EDGAR's latest-filings feed holds each form's newest 100)."""
        import urllib.parse
        seen, found = set(), []
        for form in forms:
            for f in parse_latest(self._get_text(LATEST_URL.format(form=urllib.parse.quote(form)))):
                if f['acc'] in seen or (since is not None and f['accepted'] <= pd.Timestamp(since)):
                    continue
                seen.add(f['acc'])
                found.append(f)
        rows, times = [], []
        for f in sorted(found, key=lambda x: x['accepted']):
            tickers = self._tickers_of(f['cik'])
            row = {'form': f['form'], 'company': f['company'], 'cik': f['cik'], 'tickers': ','.join(tickers),
                   'items': f['items'], 'url': f['index_url']}
            release = None
            if f['form'].upper().startswith('8-K'):
                try:
                    names = self._index(f['cik'], f['acc'])
                    main = primary_doc(names)
                    if main:
                        release = self._read_8k(f['cik'], f['acc'], ARCHIVE_URL.format(cik=f['cik'], acc=f['acc'], doc=main), names)
                except Exception as exc:
                    row['note'] = f'document not read: {type(exc).__name__}'
            ev = classify(f['form'], f['items'], release['text'] if release else '')
            row['events'] = ','.join(ev)
            if release and release.get('press_url'):
                row['press_release'] = release['press_url']
                self._articles.append(self._press_article(tickers, f['company'], f['acc'], f['accepted'], release, ev, f['form']))
            rows.append(row)
            times.append(f['accepted'])
        self._flush_articles()
        return _indexed(rows, times, ['form', 'company', 'cik', 'tickers', 'items', 'url', 'events'])

    def keys(self) -> dict[str, KeySpec]:
        return {'facts': KeySpec(
            output_kind='frames', params={'ticker': str, 'concepts': list}, incremental=False,
            default_interval=24 * 3600,
            description='Reported XBRL facts per concept: quarterly and annual values, by filing time.',
            path='filings/{ticker}'),
            'filings': KeySpec(
            output_kind='frame', params={'ticker': str}, incremental=True, default_interval=24 * 3600,
            description='Every filing with its events (M&A, earnings, dividends, legal, insider trades, large holders).',
            path='filing_events/{ticker}'),
            'reports': KeySpec(
            output_kind='frames', params={'ticker': str}, incremental=True, default_interval=24 * 3600,
            description='Every report by type (10-K, 10-Q, 8-K and the rest), each type its own dated text series.',
            path='reports/{ticker}'),
            'latest': KeySpec(
            output_kind='frame', params={'forms': list}, incremental=True, default_interval=300,
            description="New filings market-wide from EDGAR's latest-filings feed, minutes after release: "
                        'form, company, tickers, items and events; press releases go to the articles.',
            path='filing_events/_latest')}

    def _cik_map(self) -> dict[str, int]:
        """Ticker -> CIK for every SEC filer with a ticker, refreshed daily."""
        with self._ciks_lock:
            cls = type(self)
            if not cls._ciks or time.time() - cls._ciks_at > 86400:
                data = get_json(TICKERS_URL, headers=self._headers, throttle=_THROTTLE)
                cls._ciks = {v['ticker'].upper(): int(v['cik_str']) for v in data.values()}
                cls._ciks_at = time.time()
        return cls._ciks

    def _cik(self, ticker: str) -> int:
        cik = self._cik_map().get(ticker.upper().replace('.', '-'))
        if cik is None:
            raise ValueError(f'ticker {ticker!r} not found in SEC company_tickers.json')
        return cik

    def fetch(self, key: str, params: dict, since: datetime | None):
        if key == 'filings':
            return self._filings(params['ticker'], since, int(params.get('backfill_days', 180)))
        if key == 'reports':
            return self._reports(params['ticker'], since)
        if key == 'latest':
            return self._latest(list(params.get('forms') or LATEST_FORMS), since)
        if key != 'facts':
            raise KeyError(f'edgar has no key {key!r}')
        if list(params['concepts']) == ['@statements']:
            params = {**params, 'concepts': STATEMENTS}
        facts = get_json(FACTS_URL.format(cik=self._cik(params['ticker'])), headers=self._headers,
                         timeout=60, throttle=_THROTTLE).get('facts', {})
        out: dict[str, pd.DataFrame] = {}
        for spec in params['concepts']:
            names = [n.strip() for n in str(spec).split('|') if n.strip()]
            # Companies switch tags over time (Apple: Revenues -> RevenueFromContract... in 2018),
            # so every listed alternative is merged; per period the earliest filing wins.
            points = []
            for n in names:
                for ns in _NAMESPACES:
                    units = facts.get(ns, {}).get(n, {}).get('units', {})
                    unit = next((u for u in _UNITS if u in units), next(iter(units), None))
                    if unit:
                        points.extend(units[unit])
            if not points:
                continue
            for suffix, keep in (('', _is_quarterly), ('.annual', _is_annual)):
                first: dict[tuple, dict] = {}            # (start, end) -> earliest filing
                for p in points:
                    if keep(p) and p.get('filed'):
                        k = (p.get('start'), p['end'])
                        if k not in first or p['filed'] < first[k]['filed']:
                            first[k] = p
                if not first:
                    continue
                pts = list(first.values())
                filed = pd.Series(pd.to_datetime([p['filed'] for p in pts], utc=True) + pd.Timedelta(days=1))
                frame = pd.DataFrame({'value': [float(p['val']) for p in pts]})
                out[names[0] + suffix] = point_in_time(filed, pd.Series([p['end'] for p in pts]), frame)
        if not out:
            raise ValueError(f"{params['ticker']}: none of {params['concepts']} are reported")
        return out


    def _get_text(self, url: str) -> str:
        import urllib.request
        _THROTTLE.wait()
        req = urllib.request.Request(url, headers=self._headers)
        with urllib.request.urlopen(req, timeout=60) as r:
            return r.read().decode('utf-8', 'replace')

    def _filings(self, ticker: str, since: datetime | None, backfill_days: int) -> pd.DataFrame:
        cik = self._cik(ticker)
        rec = get_json(SUBMISSIONS_URL.format(cik=cik), headers=self._headers, timeout=60,
                       throttle=_THROTTLE).get('filings', {}).get('recent', {})
        n = len(rec.get('accessionNumber', []))
        deep_from = pd.Timestamp(since) if since else pd.Timestamp.now(tz='UTC') - pd.Timedelta(days=backfill_days)
        rows, times = [], []
        for i in range(n):
            accepted = pd.Timestamp(rec['acceptanceDateTime'][i])
            accepted = accepted.tz_localize('UTC') if accepted.tzinfo is None else accepted.tz_convert('UTC')
            if since is not None and accepted <= pd.Timestamp(since):
                continue
            form = rec['form'][i]
            items = (rec.get('items') or [''] * n)[i] or ''
            doc = rec['primaryDocument'][i]
            acc = rec['accessionNumber'][i].replace('-', '')
            url = ARCHIVE_URL.format(cik=cik, acc=acc, doc=doc)
            row = {'form': form, 'items': items, 'title': (rec.get('primaryDocDescription') or [''] * n)[i] or '', 'url': url}
            deep = accepted >= deep_from
            release = None
            try:
                if deep and form.upper().startswith('8-K'):
                    release = self._read_8k(cik, acc, url)
                if deep and form in ('4', '4/A'):
                    row.update(parse_form4(self._get_text(ARCHIVE_URL.format(
                        cik=cik, acc=acc, doc=re.sub(r'^xslF345X\d+/', '', doc)))))
            except Exception as exc:          # a missing document doesn't lose the filing
                row['note'] = f'document not read: {type(exc).__name__}'
            ev = classify(form, items, release['text'] if release else '')
            if row.get('buy_shares'):
                ev.append('insider_buy')
            if row.get('sell_shares'):
                ev.append('insider_sell')
            row['events'] = ','.join(ev)
            if release and release.get('press_url'):
                row['press_release'] = release['press_url']
                self._articles.append(self._press_article([ticker.upper()], ticker.upper(), acc, accepted, release, ev, row['title']))
            rows.append(row)
            times.append(accepted)
        self._flush_articles()
        return _indexed(rows, times, ['form', 'items', 'title', 'url', 'events'])


    def _submissions(self, cik: int, full: bool) -> list[dict]:
        """The company's filings as dicts (accession, accepted, form, report date, document, description), newest
        first; with full, the older pages too."""
        data = get_json(SUBMISSIONS_URL.format(cik=cik), headers=self._headers, timeout=60, throttle=_THROTTLE)
        blocks = [data.get('filings', {}).get('recent', {})]
        if full:
            for f in data.get('filings', {}).get('files', []) or []:
                blocks.append(get_json(SUBMISSIONS_PAGE_URL.format(name=f['name']), headers=self._headers,
                                       timeout=60, throttle=_THROTTLE))
        out = []
        for b in blocks:
            n = len(b.get('accessionNumber', []))
            col = lambda k: b.get(k) or [''] * n
            for i in range(n):
                out.append({'acc': b['accessionNumber'][i], 'accepted': col('acceptanceDateTime')[i], 'form': col('form')[i],
                            'filed': col('filingDate')[i], 'period': col('reportDate')[i], 'doc': col('primaryDocument')[i],
                            'title': col('primaryDocDescription')[i]})
        return out

    def _reports(self, ticker: str, since: datetime | None) -> dict[str, pd.DataFrame]:
        cik = self._cik(ticker)
        rows: dict[str, tuple[list, list]] = {}
        for f in self._submissions(cik, full=since is None):
            accepted = pd.Timestamp(f['accepted'] or f['filed'])
            accepted = accepted.tz_localize('UTC') if accepted.tzinfo is None else accepted.tz_convert('UTC')
            if since is not None and accepted <= pd.Timestamp(since):
                continue
            form = (f['form'] or '').strip() or 'unknown'
            acc = f['acc'].replace('-', '')
            url = ARCHIVE_URL.format(cik=cik, acc=acc, doc=f['doc']) if f['doc'] else ''
            row = {'form': form, 'filed': f['filed'], 'period': f['period'], 'title': f['title'], 'url': url, 'text': ''}
            if url and form.upper().startswith(OFFERING_PREFIXES):
                row['note'] = 'offering document: listed, not read; see url'
            elif url and form.upper() not in NO_TEXT_FORMS and not _readable(f['doc']):
                row['note'] = 'document is not text (e.g. a PDF); see url'
            elif url and form.upper() not in NO_TEXT_FORMS:
                try:
                    row['text'] = _text(self._get_text(url)).strip()[:REPORT_TEXT_MAX]
                except Exception as exc:          # a missing document doesn't lose the filing
                    row['note'] = f'document not read: {type(exc).__name__}'
            r, t = rows.setdefault(_part_name(form), ([], []))
            r.append(row)
            t.append(accepted)
        return {form: _indexed(r, t, ['form', 'filed', 'period', 'title', 'url', 'text']) for form, (r, t) in rows.items()}


def _part_name(form: str) -> str:
    """A report type as a storage part: 'DEF 14A' -> 'DEF_14A', 'SC 13G/A' -> 'SC_13G_A'.
    The row's `form` column keeps the SEC's own spelling."""
    return re.sub(r'[^A-Za-z0-9_.+-]+', '_', form).strip('_') or 'unknown'


def _indexed(rows: list[dict], times: list, empty_cols: list[str]) -> pd.DataFrame:
    """Filing rows indexed by acceptance time."""
    cols = sorted({k for r in rows for k in r}) or empty_cols
    frame = pd.DataFrame(rows, columns=cols)
    if not rows:
        frame.index = pd.DatetimeIndex([], tz='UTC', name='accepted')
        return frame
    frame['_t'] = times
    frame = frame.sort_values('_t', kind='stable')
    # filings accepted in the same second: offset by microseconds so every row keeps its own time
    offset = pd.to_timedelta(frame.groupby('_t').cumcount(), unit='us')
    frame.index = pd.DatetimeIndex(frame.pop('_t') + offset, name='accepted')
    return frame


def register(registry) -> None:
    registry.register('edgar', EdgarConnector)
