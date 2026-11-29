"""Articles: news releases and announcements, one row each (wh_articles).

Written by
  EDGAR       a filing's press release (8-K exhibit 99.x), with the filing's events
              (kind 'press_release', source 'sec_edgar')
  FRED        each new macro reading as it is first published (kind 'macro_release', source 'fred')
  anyone      the hub command articles_add: news from any feed or by hand (kind 'news' by default)
Read with the hub command articles (by symbol, kind, event, words, time).

`key` makes adding idempotent: the same article added twice is stored once (the newer text wins
only when the first had none). Body text is capped at 200 kB.
"""
from __future__ import annotations

from datetime import datetime

from hub_services.common import pg

SCHEMA = """
CREATE TABLE IF NOT EXISTS wh_articles (
  article_id   bigserial PRIMARY KEY,
  key          text NOT NULL UNIQUE,              -- e.g. sec:<accession>:<doc>, fred:<series>:<date>, a URL
  published_at timestamptz NOT NULL,
  source       text NOT NULL,                     -- sec_edgar | fred | any feed name
  kind         text NOT NULL DEFAULT 'news',      -- press_release | macro_release | news
  title        text NOT NULL,
  url          text,
  symbols      text[] NOT NULL DEFAULT '{}',
  events       text[] NOT NULL DEFAULT '{}',      -- merger_acquisition, dividend, legal, material_transaction ...
  summary      text,
  body         text,
  data         jsonb,                             -- anything else (a macro reading's value and period ...)
  fetched_at   timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS wh_articles_time ON wh_articles (published_at DESC);
CREATE INDEX IF NOT EXISTS wh_articles_symbols ON wh_articles USING gin (symbols);
CREATE INDEX IF NOT EXISTS wh_articles_events ON wh_articles USING gin (events);
"""

KINDS = ('press_release', 'macro_release', 'news')
MAX_BODY = 200_000
_ready = False


def ensure_schema() -> None:
    global _ready
    if _ready:
        return
    with pg.conn() as c:
        c.execute(SCHEMA)
    _ready = True


def _words(v) -> list[str]:
    """A comma-separated string or a list -> sorted distinct non-empty strings."""
    items = v.split(',') if isinstance(v, str) else (v or [])
    return sorted({str(x).strip() for x in items if str(x).strip()})


def clean(row: dict) -> dict:
    """One article as stored: required fields checked, lists and text tidied (pure, tested)."""
    title = str(row.get('title') or '').strip()
    key = str(row.get('key') or row.get('url') or '').strip()
    if not title or not key:
        raise ValueError('an article needs a title and a key or url')
    when = row.get('published_at')
    if not when:
        raise ValueError(f'article {key!r} needs published_at')
    if isinstance(when, str):
        when = datetime.fromisoformat(when.replace('Z', '+00:00'))
    symbols = sorted({s.upper() for s in _words(row.get('symbols'))})
    events = _words(row.get('events'))
    body = row.get('body')
    return {
        'key': key[:1000], 'published_at': when, 'source': str(row.get('source') or 'manual')[:100],
        'kind': str(row.get('kind') or 'news'), 'title': title[:1000], 'url': row.get('url') or None,
        'symbols': symbols, 'events': events, 'summary': (str(row['summary'])[:4000] if row.get('summary') else None),
        'body': (str(body)[:MAX_BODY] if body else None), 'data': row.get('data'),
    }


def add(rows: list[dict]) -> int:
    """Store articles; returns how many were new."""
    if not rows:
        return 0
    ensure_schema()
    new = 0
    with pg.conn() as c:
        for r in (clean(x) for x in rows):
            got = c.execute("""
                INSERT INTO wh_articles (key, published_at, source, kind, title, url, symbols, events, summary, body, data)
                VALUES (%(key)s, %(published_at)s, %(source)s, %(kind)s, %(title)s, %(url)s, %(symbols)s, %(events)s,
                        %(summary)s, %(body)s, %(data)s)
                ON CONFLICT (key) DO UPDATE SET body = coalesce(wh_articles.body, EXCLUDED.body),
                                                events = (SELECT array(SELECT DISTINCT unnest(wh_articles.events || EXCLUDED.events)))
                RETURNING (xmax = 0) AS inserted""", {**r, 'data': pg.Jsonb(r['data']) if r['data'] is not None else None}).fetchone()
            new += 1 if got and got['inserted'] else 0
    return new


def search(symbol: str | None = None, kind: str | None = None, event: str | None = None, words: str | None = None,
           since: str | None = None, limit: int = 50, with_body: bool = False) -> list[dict]:
    ensure_schema()
    where, args = [], []
    if symbol:
        where.append('%s = ANY(symbols)'); args.append(symbol.upper())
    if kind:
        where.append('kind = %s'); args.append(kind)
    if event:
        where.append('%s = ANY(events)'); args.append(event)
    if words:
        where.append("(title ILIKE %s OR summary ILIKE %s)"); args += [f'%{words}%', f'%{words}%']
    if since:
        where.append('published_at >= %s'); args.append(since)
    cols = 'article_id, key, published_at, source, kind, title, url, symbols, events, summary, data' + (', body' if with_body else '')
    sql = f"SELECT {cols} FROM wh_articles {'WHERE ' + ' AND '.join(where) if where else ''} ORDER BY published_at DESC LIMIT %s"
    with pg.conn() as c:
        rows = c.execute(sql, (*args, max(1, min(int(limit), 500)))).fetchall()
    return [{**r, 'published_at': r['published_at'].isoformat()} for r in rows]
