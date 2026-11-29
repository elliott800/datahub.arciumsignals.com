"""The Data Hub bot manager: everything the hub runs on a schedule is a named bot, registered in wh_bots.

Two sorts of bot:
  job bots    a family of hooks (wh_hooks.bot): each hook fetches or computes one series on its own schedule, and its
              bot is the collector or processor it belongs to (fred-collector, options-eod-collector, stats-bot ...).
              The bot's row sums its hooks up (jobs, on, failing, last run, next run); switching the bot off holds
              every one of its hooks (catalog.due_hooks skips them), on lets them run again.
  task bots   a timed task inside a hub process (the storage pass, the watchlist pass, the tick flush ...). Each run is
              logged in wh_bot_runs with its outcome; switched off, the process skips it.

Kinds: collector (brings data in from outside), processor (computes new series from recorded data), maintenance
(keeps the warehouse in shape). The source manager registers its bots at start and refreshes the job bots' rows
every minute; the other processes register their task bots. Hub commands: bots (the list), bot_enable {name, enabled}.
"""
from __future__ import annotations

import json
import threading
import time
import traceback
from contextlib import contextmanager

from hub_services.common import pg

KINDS = ('collector', 'processor', 'maintenance')

# A hook's bot, from its connection, key and who submitted it. First match wins; else <connection>-collector.
#   (connection, key prefix or None, submitted_by or None) -> (bot, kind, description)
JOB_BOTS = [
    ('yahoo', 'options.chain', 'tracker:Options', 'options-eod-collector', 'collector',
     'End-of-day option chains for the Dow 30, the Nasdaq 100 and the tracked funds: every expiry 4 days to 2 years '
     'out, 30 strikes either side of spot, with bid, ask, last, volume, open interest, implied volatility and greeks'),
    ('yahoo', 'options.chain', None, 'yahoo-options-collector', 'collector', 'Option chains from Yahoo (other trackers)'),
    ('yahoo', 'stocks.earnings', None, 'earnings-estimates-collector', 'collector',
     "Each stock's EPS estimate and reported EPS at every announcement, and a daily snapshot of the consensus for "
     'this and next quarter'),
    ('yahoo', 'breadth', None, 'breadth-collector', 'collector',
     "Market breadth: the share of an index's members above their 50-week average"),
    ('yahoo', None, None, 'yahoo-collector', 'collector', 'Yahoo bars and valuation snapshots'),
    ('datahub', 'stats', None, 'stats-bot', 'processor',
     'Per-stock statistics from recorded financials and prices: LTM financials, ratios, EV, EV/EBITDA, P/E, P/B, '
     'dividend yield, beta, WACC, DCF, earnings surprise (SUE)'),
    ('datahub', 'estimates', None, 'earnings-estimates-bot', 'processor',
     'Per announcement: the EPS estimate then and a month before, the actual, and the next quarter estimate as of '
     'the announcement, with the surprise'),
    ('datahub', 'filings', None, 'filing-ticks-bot', 'processor',
     "Tick series of each stock's 8-K, Form 4 and 13D filings, from the recorded EDGAR filings"),
    ('fred', None, None, 'fred-collector', 'collector',
     'FRED economic series: current values, first releases and every revision (ALFRED vintages)'),
    ('oanda_practice', None, None, 'oanda-collector', 'collector',
     'OANDA practice: candles at every rate, order books and position books for the tracked instruments'),
    ('sec_edgar', None, None, 'edgar-collector', 'collector',
     "SEC EDGAR: each company's financial statements (XBRL facts), filings with their events, and report texts"),
    ('holdings', None, None, 'fund-holdings-collector', 'collector',
     "Fund holdings (SSGA, Vanguard, Nasdaq, SEC): the members of each tracked fund"),
    ('webull_stocks', None, None, 'webull-collector', 'collector',
     'Webull stock and ETF bars for the watchlist (the Dow 30, the Nasdaq 100 and the tracked ETFs)'),
    ('cboe', None, None, 'cboe-putcall-collector', 'collector', 'Cboe put/call ratios'),
    ('cftc_cot', None, None, 'cftc-cot-collector', 'collector', "CFTC Commitments of Traders positions"),
    ('sovereign', None, None, 'sovereign-ratings-collector', 'collector',
     'Sovereign credit ratings and outlooks by agency for every rated country'),
]


def job_bot(connection: str, key: str, submitted_by: str | None) -> tuple[str, str, str]:
    """(bot, kind, description) for a hook (pure, tested)."""
    for conn, prefix, by, bot, kind, desc in JOB_BOTS:
        if conn == connection and (prefix is None or key == prefix or key.startswith(prefix + '.')) \
                and (by is None or submitted_by == by):
            return bot, kind, desc
    return f'{connection.replace("_", "-")}-collector', 'collector', f'Recordings from the {connection} connection'


# ── the registry ─────────────────────────────────────────────────────────────────────────────────────────────────────

def register(name: str, kind: str, description: str, process: str, schedule: str,
             interval_seconds: int | None = None, source: str = 'task') -> None:
    """Add a bot, or update what it is (its on/off switch and history are kept)."""
    assert kind in KINDS, kind
    with pg.conn() as c:
        c.execute("""
            INSERT INTO wh_bots (name, kind, description, process, schedule, interval_seconds, source)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (name) DO UPDATE SET kind = EXCLUDED.kind, description = EXCLUDED.description,
              process = EXCLUDED.process, schedule = EXCLUDED.schedule, interval_seconds = EXCLUDED.interval_seconds,
              source = EXCLUDED.source, updated_at = now()""",
                  (name, kind, description, process, schedule, interval_seconds, source))


_enabled: dict = {'at': 0.0, 'off': set()}


def disabled() -> set[str]:
    """The bots switched off (cached for 30 seconds)."""
    if time.monotonic() - _enabled['at'] > 30:
        try:
            with pg.conn() as c:
                _enabled['off'] = {r['name'] for r in c.execute('SELECT name FROM wh_bots WHERE NOT enabled').fetchall()}
        except Exception:
            pass
        _enabled['at'] = time.monotonic()
    return _enabled['off']


def set_enabled(name: str, enabled: bool) -> dict:
    with pg.conn() as c:
        row = c.execute('UPDATE wh_bots SET enabled = %s, updated_at = now() WHERE name = %s RETURNING name, enabled',
                        (enabled, name)).fetchone()
    _enabled['at'] = 0.0
    if not row:
        raise KeyError(f'no bot {name!r}')
    return dict(row)


@contextmanager
def running(name: str, next_in: float | None = None, log_run: bool = True):
    """One run of a task bot: wh_bots gets its last run and outcome, and (log_run) wh_bot_runs a row; a task that
    runs every few seconds keeps only the bot's row. Yields a dict for the run's summary."""
    summary: dict = {}
    t0 = time.time()
    rid = None
    with pg.conn() as c:
        if log_run:
            rid = c.execute("INSERT INTO wh_bot_runs (bot, status) VALUES (%s, 'running') RETURNING id", (name,)).fetchone()['id']
        c.execute("UPDATE wh_bots SET last_status = 'running', last_run_at = now() WHERE name = %s", (name,))
    status, error = 'ok', None
    try:
        yield summary
    except Exception as exc:
        status, error = 'error', f'{type(exc).__name__}: {exc}\n{traceback.format_exc()[-1500:]}'
        raise
    finally:
        summary.setdefault('seconds', round(time.time() - t0, 1))
        body = json.dumps(summary, default=str)
        try:
            with pg.conn() as c:
                if rid is not None:
                    c.execute("""UPDATE wh_bot_runs SET status = %s, error = %s, summary = %s::jsonb, finished_at = now()
                                 WHERE id = %s""", (status, error, body, rid))
                c.execute("""UPDATE wh_bots SET last_status = %s, last_error = %s, last_summary = %s::jsonb,
                               runs = runs + 1, failures = failures + %s,
                               next_run_at = CASE WHEN %s::float IS NULL THEN next_run_at
                                                  ELSE now() + make_interval(secs => %s::float) END
                             WHERE name = %s""",
                          (status, error, body, 1 if status == 'error' else 0, next_in, next_in, name))
        except Exception:
            pass


def task_bot_wrap(name: str, fn, next_in: float | None = None, log_run: bool = True):
    """fn wrapped to run as a run of bot `name`, skipped while the bot is off."""
    def run():
        if name in disabled():
            return
        with running(name, next_in, log_run) as s:
            out = fn()
            if isinstance(out, dict):
                s.update({k: v for k, v in out.items() if isinstance(v, (int, float, str, bool)) or v is None})
    run.__name__ = f'bot:{name}'
    return run


# ── job bots: assign hooks, and sum them up ─────────────────────────────────────────────────────────────────────────

def assign_hooks(process: str = 'source_manager') -> int:
    """Give every hook its bot (wh_hooks.bot) and register the job bots. Returns hooks (re)assigned."""
    with pg.conn() as c:
        groups = c.execute("""SELECT connection_name, key, submitted_by, array_agg(hook_id) AS ids, bool_or(bot IS NULL) AS new
                              FROM wh_hooks GROUP BY 1, 2, 3""").fetchall()
    changed, seen = 0, {}
    for g in groups:
        bot, kind, desc = job_bot(g['connection_name'], g['key'], g['submitted_by'])
        seen[bot] = (kind, desc)
        with pg.conn() as c:
            changed += c.execute('UPDATE wh_hooks SET bot = %s WHERE hook_id = ANY(%s) AND bot IS DISTINCT FROM %s',
                                 (bot, g['ids'], bot)).rowcount
    for bot, (kind, desc) in seen.items():
        register(bot, kind, desc, process, 'each job on its own schedule', None, source='jobs')
    return changed


def refresh_job_bots() -> None:
    """Sum each job bot's hooks into its wh_bots row."""
    with pg.conn() as c:
        c.execute("""
            UPDATE wh_bots b SET jobs = s.jobs, jobs_on = s.jobs_on, failing = s.failing, last_run_at = s.last_run,
                   next_run_at = s.next_run, last_status = CASE WHEN s.jobs_on = 0 THEN 'idle'
                                                               WHEN s.failing > 0 THEN 'failing' ELSE 'ok' END,
                   last_error = s.error, schedule = s.schedule, updated_at = now()
            FROM (SELECT bot, count(*) AS jobs, count(*) FILTER (WHERE enabled) AS jobs_on,
                         count(*) FILTER (WHERE enabled AND last_status NOT IN ('ok')) AS failing,
                         max(last_run_at) AS last_run, min(next_run_at) FILTER (WHERE enabled) AS next_run,
                         (array_agg(left(last_error, 300) ORDER BY last_run_at DESC)
                            FILTER (WHERE enabled AND last_status NOT IN ('ok')))[1] AS error,
                         CASE WHEN count(DISTINCT params->>'session') FILTER (WHERE enabled) = 1
                                   AND max(params->>'session') = 'us_close' THEN 'daily after the US close'
                              WHEN min(interval_seconds) FILTER (WHERE enabled) = max(interval_seconds) FILTER (WHERE enabled)
                                   THEN 'every ' || (min(interval_seconds) FILTER (WHERE enabled))::text || ' s'
                              ELSE 'every ' || (min(interval_seconds) FILTER (WHERE enabled))::text || ' to '
                                   || (max(interval_seconds) FILTER (WHERE enabled))::text || ' s, by job' END AS schedule
                  FROM wh_hooks WHERE bot IS NOT NULL GROUP BY bot) s
            WHERE b.name = s.bot AND b.source = 'jobs'""")
        c.execute("DELETE FROM wh_bot_runs WHERE started_at < now() - interval '30 days'")


def listing() -> list[dict]:
    with pg.conn() as c:
        return [dict(r) for r in c.execute("""
            SELECT name, kind, source, process, enabled, schedule, jobs, jobs_on, failing, last_status, last_run_at,
                   next_run_at, runs, failures, left(last_error, 300) AS last_error, last_summary, description
            FROM wh_bots ORDER BY kind, name""").fetchall()]
