"""The stock watchlist: every stock in the tracked ETFs plus any added by hand, each with
candle hooks at every rate on the stock source (Webull).

settings (source_manager.settings "watchlist"):
  funds         {"SPY": "ssga", "QQQ": "nasdaq", "VUG": "vanguard", "IWO": "sec", ...}
                -> holdings hooks <area>.holdings on the "holdings" connection
  source        {"connection": "webull", "stocks": "stocks.candles", "etfs": "etfs.candles"}
  coarse_rates  ["M", "W", "D"]                 loaded first, full history
  fine_rates    ["H1", "M30", "M15", "M5", "M1"] added once the stock's daily bars are in
  every         {"M1": 1800, ...}               refresh interval per rate (seconds)
  retention_days {"M1": 90}                     older bars of that rate are deleted

Adding a stock (by hand or because a fund holds it) queues it; each pass submits its coarse
hooks, and its fine hooks once the daily hook has stored bars — so every stock gets its full
monthly/weekly/daily history first, then intraday as far back as the source keeps it. Nothing
is submitted while the source can't serve stock bars (e.g. no market-data subscription): the
stocks wait with that reason and start by themselves once it can.
"""
from __future__ import annotations

import re
import time
from datetime import datetime, timezone

from hub_services.common import pg
from hub_services.source_manager.broker.holdings_source_api import STOCK_TICKER

SCHEMA = """
CREATE TABLE IF NOT EXISTS wh_watchlist (
  symbol     text PRIMARY KEY,
  sources    text[] NOT NULL DEFAULT '{}',      -- 'manual' and/or 'fund:SPY', 'fund:IWO', ...
  kind       text NOT NULL DEFAULT 'stocks',    -- stocks | etfs (which source key serves it)
  added_by   text,
  added_at   timestamptz NOT NULL DEFAULT now(),
  stage      text NOT NULL DEFAULT 'queued',    -- queued | coarse | fine | waiting | error
  note       text,
  updated_at timestamptz NOT NULL DEFAULT now()
);
"""


def _now() -> datetime:
    return datetime.now(timezone.utc)


def ensure_schema() -> None:
    with pg.conn() as c:
        c.execute(SCHEMA)


# ── membership ────────────────────────────────────────────────────────────────
def add(symbols: list[str], source: str = 'manual', by: str | None = None, kind: str = 'stocks') -> int:
    """Add symbols (or a source tag to symbols already there). Returns how many are new."""
    new = 0
    with pg.conn() as c:
        for s in sorted({str(x).strip().upper() for x in symbols if str(x).strip()}):
            r = c.execute("""
                INSERT INTO wh_watchlist (symbol, sources, kind, added_by) VALUES (%s, ARRAY[%s::text], %s, %s)
                ON CONFLICT (symbol) DO UPDATE SET
                  sources = CASE WHEN %s::text = ANY(wh_watchlist.sources) THEN wh_watchlist.sources
                                 ELSE array_append(wh_watchlist.sources, %s::text) END,
                  updated_at = now()
                RETURNING (xmax = 0) AS inserted
            """, (s, source, kind, by, source, source)).fetchone()
            new += 1 if r['inserted'] else 0
    return new


def remove(symbols: list[str], source: str = 'manual') -> int:
    """Drop a source tag; a symbol with no sources left leaves the watchlist, and the hooks the
    watchlist made for it stop running (its stored bars stay)."""
    gone = []
    with pg.conn() as c:
        for s in {str(x).strip().upper() for x in symbols}:
            c.execute("UPDATE wh_watchlist SET sources = array_remove(sources, %s::text), updated_at = now() "
                      "WHERE symbol = %s", (source, s))
            if c.execute("DELETE FROM wh_watchlist WHERE symbol = %s AND cardinality(sources) = 0", (s,)).rowcount:
                gone.append(s)
        if gone:
            c.execute("UPDATE wh_hooks SET enabled = false, updated_at = now() "
                      "WHERE submitted_by = 'watchlist' AND upper(params->>'instrument') = ANY(%s::text[])", (gone,))
    return len(gone)


def fund_members(connection: str = 'holdings') -> dict[str, set[str]]:
    """Latest stored holdings per fund: {fund: {tickers}} from the holdings hooks' records."""
    out: dict[str, set[str]] = {}
    with pg.conn() as c:
        hooks = c.execute("SELECT hook_id, params->>'fund' AS fund FROM wh_hooks "
                          "WHERE connection_name = %s AND key LIKE '%%.holdings'", (connection,)).fetchall()
        for h in hooks:
            rows = c.execute("""
                SELECT data->>'ticker' AS t FROM wh_records
                WHERE hook_id = %s AND idx_time >= (SELECT date_trunc('second', max(idx_time)) FROM wh_records
                                                    WHERE hook_id = %s)
            """, (h['hook_id'], h['hook_id'])).fetchall()
            if rows:
                # stocks only (older stored holdings can still carry futures or odd ids)
                out.setdefault(h['fund'].upper(), set()).update(
                    r['t'] for r in rows if r['t'] and re.fullmatch(STOCK_TICKER, r['t']))
    return out


def fund_top(fund: str, n: int, connection: str = 'holdings') -> list[str]:
    """A fund's n largest stock holdings by weight, from its latest stored holdings."""
    with pg.conn() as c:
        h = c.execute("SELECT hook_id FROM wh_hooks WHERE connection_name = %s AND key LIKE '%%.holdings' "
                      "AND upper(params->>'fund') = %s LIMIT 1", (connection, fund.upper())).fetchone()
        if not h:
            return []
        rows = c.execute("""
            SELECT data->>'ticker' AS t, (data->>'weight')::float8 AS w FROM wh_records
            WHERE hook_id = %s AND idx_time >= (SELECT date_trunc('second', max(idx_time)) FROM wh_records WHERE hook_id = %s)
        """, (h['hook_id'], h['hook_id'])).fetchall()
    ranked = sorted((r for r in rows if r['t'] and re.fullmatch(STOCK_TICKER, r['t'])), key=lambda r: -(r['w'] or 0))
    out: list[str] = []
    for r in ranked:                    # share classes (GOOGL, GOOG) count once each as listed
        if r['t'] not in out:
            out.append(r['t'])
        if len(out) == n:
            break
    return out


def sync_funds(funds: list[str]) -> dict:
    """Make the 'fund:X' tags match the funds' latest holdings: new members are added, stocks
    a fund no longer holds lose that tag (and leave if nothing else keeps them)."""
    members = fund_members()
    added = dropped = 0
    for fund in funds:
        if fund not in members:
            continue                      # holdings not fetched yet: change nothing
        tag = f'fund:{fund}'
        added += add(sorted(members[fund]), tag, by='holdings')
        with pg.conn() as c:
            stale = [r['symbol'] for r in c.execute(
                "SELECT symbol FROM wh_watchlist WHERE %s::text = ANY(sources) AND NOT (symbol = ANY(%s::text[]))",
                (tag, sorted(members[fund]))).fetchall()]
        dropped += remove(stale, tag) if stale else 0
    return {'added': added, 'dropped': dropped, 'funds_with_holdings': sorted(members)}


def listing(limit: int = 5000) -> list[dict]:
    with pg.conn() as c:
        return c.execute("SELECT symbol, sources, kind, stage, note, added_at, updated_at FROM wh_watchlist "
                         "ORDER BY symbol LIMIT %s", (limit,)).fetchall()


def counts() -> dict:
    with pg.conn() as c:
        rows = c.execute("SELECT stage, count(*) n FROM wh_watchlist GROUP BY stage").fetchall()
    return {r['stage']: r['n'] for r in rows}


def set_stage(symbols: list[str], stage: str, note: str | None = None) -> None:
    if not symbols:
        return
    with pg.conn() as c:
        c.execute("UPDATE wh_watchlist SET stage = %s, note = %s, updated_at = now() WHERE symbol = ANY(%s)",
                  (stage, note, symbols))


def daily_done(connection: str, keys: list[str]) -> set[str]:
    """Symbols whose daily hook has stored bars."""
    with pg.conn() as c:
        rows = c.execute("""
            SELECT DISTINCT h.params->>'instrument' AS s FROM wh_hooks h
            JOIN wh_series s ON s.hook_id = h.hook_id AND s.n_rows > 0
            WHERE h.connection_name = %s AND h.key = ANY(%s) AND h.params->>'data_rate' = 'D'
        """, (connection, keys)).fetchall()
    return {r['s'] for r in rows}


# ── batch refresh: keep backfilled hooks current, 20 symbols a request ─────────
RATE_SECONDS = {'M1': 60, 'M5': 300, 'M15': 900, 'M30': 1800, 'H1': 3600, 'H2': 7200, 'H4': 14400,
                'D': 86400, 'W': 7 * 86400, 'M': 31 * 86400}


def refresh(connector, connection: str, key: str, rate: str, log=print) -> int:
    """New bars for every watchlist hook of (key, rate) that already holds bars, fetched with the
    connector's batch call. Returns bars stored. Hooks without bars yet are left to their own
    first run (the deep backfill)."""
    from hub_services.source_manager import records_store
    with pg.conn() as c:
        rows = c.execute("""
            SELECT h.hook_id, h.params->>'instrument' AS sym, s.last_ts
            FROM wh_hooks h JOIN wh_series s ON s.hook_id = h.hook_id AND s.store = 'ohlcv' AND s.part = ''
            WHERE h.connection_name = %s AND h.key = %s AND h.params->>'data_rate' = %s
              AND h.submitted_by = 'watchlist' AND h.enabled AND s.last_ts IS NOT NULL
            ORDER BY s.last_ts
        """, (connection, key, rate)).fetchall()
    area, step = key.split('.')[0], RATE_SECONDS.get(rate, 86400)
    now, stored = datetime.now(timezone.utc), 0
    size = getattr(connector, 'BATCH_SIZE', None) or 20
    for i in range(0, len(rows), size):
        chunk = rows[i:i + size]
        oldest = min(r['last_ts'] for r in chunk)
        count = int((now - oldest).total_seconds() / step) + 3
        try:
            frames = connector.batch_bars(area, [r['sym'] for r in chunk], rate, count)
        except Exception as exc:
            log(f'watchlist refresh {key} {rate} {chunk[0]["sym"]}..: {type(exc).__name__}: {str(exc)[:160]}')
            continue
        for r in chunk:
            df = frames.get(str(r['sym']).upper())
            if df is None or df.empty:
                continue
            df = df[df.index > r['last_ts']]
            if not df.empty:
                stored += records_store.write(r['hook_id'], records_store.normalize(df, 'frame'), '')
    return stored


# ── retention ─────────────────────────────────────────────────────────────────
def apply_retention(retention_days: dict[str, int], log=print) -> int:
    """Delete bars older than the retention for their rate (e.g. M1 kept 90 days)."""
    deleted = 0
    for rate, days in (retention_days or {}).items():
        with pg.conn() as c:
            n = c.execute("""
                DELETE FROM wh_ohlcv o USING wh_series s, wh_hooks h
                WHERE o.series_id = s.series_id AND s.hook_id = h.hook_id
                  AND h.params->>'data_rate' = %s AND o.ts < now() - make_interval(days => %s)
            """, (rate, int(days))).rowcount
            if n:
                c.execute("""
                    UPDATE wh_series s SET n_rows = sub.n, first_ts = sub.f
                    FROM (SELECT o.series_id, count(*) n, min(o.ts) f FROM wh_ohlcv o
                          JOIN wh_series s2 ON s2.series_id = o.series_id
                          JOIN wh_hooks h ON h.hook_id = s2.hook_id AND h.params->>'data_rate' = %s
                          GROUP BY o.series_id) sub
                    WHERE s.series_id = sub.series_id
                """, (rate,))
        if n:
            log(f'retention: {rate} older than {days} days: {n} bars deleted')
        deleted += n
    return deleted


class SourceGate:
    """Whether the stock source can serve bars right now (checked at most every `every` s)."""

    def __init__(self, every: int = 3600):
        self.every, self.checked, self.ok, self.reason = every, 0.0, False, 'not checked yet'

    def check(self, probe) -> tuple[bool, str]:
        if time.time() - self.checked >= self.every:
            self.checked = time.time()
            try:
                probe()
                self.ok, self.reason = True, ''
            except Exception as exc:
                self.ok, self.reason = False, f'{type(exc).__name__}: {str(exc)[:200]}'
        return self.ok, self.reason
