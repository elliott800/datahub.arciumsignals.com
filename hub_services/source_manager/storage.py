"""Storage planner: size retention so `horizon_years` of recording fits the disk budget.

Every stored stream (wh_series) gets a growth estimate in rows/year:
  - the connector's nominal rate when it knows one (e.g. OANDA M1 bars trade
    ~120 h/week -> ~375k/yr; Yahoo daily -> 252/yr), else
  - measured: rows whose timestamp falls in the last year (scaled up when the
    stream is younger than a year).
Projected rows = rows now + growth x horizon. The planner then finds ONE cap K
("keep the K most recent rows") such that

    sum_i min(projected_i, K) x bytes_per_row(store_i) + other_bytes <= budget x (1 - headroom)

Only streams whose data rate is in `trimmable_rates` (sub-minute bars by default) are
ever trimmed. Everything else (minute bars and slower, economic series, filings, books)
is protected and keeps its full history: it counts against the budget in full, and if
even that doesn't fit, the plan is flagged over_budget (new hooks refused, nothing
protected deleted) and the answer is a bigger disk. bytes_per_row is measured from the live tables once they're big
enough. K is never below min_keep_rows (what training needs);
if even that doesn't fit, the plan is flagged over_budget and new hooks are
refused until space is freed.

Runway: how many years until the database reaches the usable budget at today's growth
(trimmed streams stop growing once they reach K). The floor is MIN_RUNWAY_YEARS (2): the
horizon is never shorter, a runway under min_runway_years is flagged low_runway with a
warning, and a new intraday hook that would bring the runway under it is refused.

Settings: source_manager.settings "storage" block, overridden by the database setting
wh_settings['storage'] (edited from the site's Warehouse Controller).

prune() applies the plan: deletes each stream's rows beyond K, oldest first.
Postgres reuses the freed pages, so on-disk size levels off at the plan.
"""
from __future__ import annotations

from datetime import datetime, timezone

from hub_services.common import pg
from hub_services.source_manager import registry

GB = 1024 ** 3
DEFAULTS = {
    'budget_gb': 8.0,            # whole hub database (site tables included)
    'horizon_years': 5,
    'min_runway_years': 2,       # warn (and refuse new intraday hooks) when the disk fills sooner than this
    'headroom': 0.15,            # bloat / WAL / vacuum slack kept free inside the budget
    'min_keep_rows': 5000,
    'interval_seconds': 21600,
    'bytes_per_row': {'ohlcv': 112, 'values': 76, 'json': 600},   # until measured
    'trimmable_rates': ['S5', 'S10', 'S15', 'S30'],   # the only streams ever cut; the rest keep all history
}
TABLES = {'ohlcv': 'wh_ohlcv', 'values': 'wh_values', 'json': 'wh_records', 'options': 'wh_options'}
_MEASURE_MIN_ROWS = 50_000
MIN_RUNWAY_YEARS = 2.0          # the floor: no setting can plan for less than two years
RUNWAY_MAX_YEARS = 100.0        # beyond this the runway is reported as unlimited (None)
DB_KEYS = ('budget_gb', 'horizon_years', 'min_runway_years', 'headroom')   # editable from the site


def db_settings(c=None) -> dict:
    """The storage settings saved in the database (wh_settings['storage']); {} when none."""
    def read(conn):
        r = conn.execute("SELECT value FROM wh_settings WHERE key = 'storage'").fetchone()
        return {k: v for k, v in ((r or {}).get('value') or {}).items() if k in DB_KEYS}
    try:
        if c is not None:
            return read(c)
        with pg.conn() as conn:
            return read(conn)
    except Exception:
        return {}


def save_db_settings(values: dict, by: str | None = None) -> dict:
    clean = {k: float(v) for k, v in values.items() if k in DB_KEYS and v is not None}
    with pg.conn() as c:
        c.execute("""INSERT INTO wh_settings (key, value, updated_by) VALUES ('storage', %s, %s)
                     ON CONFLICT (key) DO UPDATE SET value = wh_settings.value || EXCLUDED.value,
                       updated_at = now(), updated_by = EXCLUDED.updated_by""", (pg.Jsonb(clean), by))
    return settings_of({}, db_settings())


def settings_of(daemon_settings: dict, db: dict | None = None) -> dict:
    cfg = dict(DEFAULTS)
    cfg.update(daemon_settings.get('storage') or {})
    cfg.update(db or {})
    cfg['bytes_per_row'] = {**DEFAULTS['bytes_per_row'], **(cfg.get('bytes_per_row') or {})}
    cfg['min_runway_years'] = max(MIN_RUNWAY_YEARS, float(cfg['min_runway_years']))
    cfg['horizon_years'] = max(float(cfg['horizon_years']), cfg['min_runway_years'])
    return cfg


def _size_at(t: float, other: float, lite: list, keep) -> float:
    """Bytes after t years: each stream's rows now + growth x t, trimmable ones capped at keep."""
    return other + sum((min(n + g * t, max(n, keep)) if (cut and keep is not None) else n + g * t) * b
                       for n, g, b, cut in lite)


def runway_years(other: float, lite: list, keep, budget: float) -> float | None:
    """Years until the database reaches `budget`; 0 if already there, None if not within 100 years."""
    if _size_at(0.0, other, lite, keep) >= budget:
        return 0.0
    if _size_at(RUNWAY_MAX_YEARS, other, lite, keep) <= budget:
        return None
    lo, hi = 0.0, RUNWAY_MAX_YEARS
    for _ in range(40):
        mid = (lo + hi) / 2
        lo, hi = (mid, hi) if _size_at(mid, other, lite, keep) <= budget else (lo, mid)
    return round(lo, 2)


def warning_for(runway: float | None, min_runway: float) -> str | None:
    if runway is None or runway >= min_runway:
        return None
    when = ('now' if runway <= 0 else f'in about {runway:.1f} years' if runway >= 1
            else f'in about {max(1, round(runway * 12))} months')
    return (f'You will run out of storage in less than {min_runway:g} years: the Data Hub reaches its budget {when}. '
            'Raise the budget or lower the data rate of the biggest sources.')


def runway_with(p: dict, store: str, rows_per_year: float) -> float | None:
    """The plan's runway if one more stream growing `rows_per_year` (in `store`) were added."""
    bpr = p['_bpr'].get(store, p['_bpr']['values'])
    return runway_years(p['_other'], p['_lite'] + [(0.0, rows_per_year, bpr, False)], p['keep_rows'], p['_budget'])


def _bytes_per_row(c, cfg: dict) -> dict:
    out = {}
    for store, table in TABLES.items():
        r = c.execute("SELECT pg_total_relation_size(%s::regclass) AS b, "
                      "(SELECT reltuples FROM pg_class WHERE oid = %s::regclass) AS n", (table, table)).fetchone()
        n = float(r['n'] or 0)
        out[store] = r['b'] / n if n >= _MEASURE_MIN_ROWS else float(cfg['bytes_per_row'][store])
    return out


def _streams(c) -> list[dict]:
    return c.execute("""
        SELECT s.series_id, s.store, s.part, s.field, s.n_rows, s.first_ts, s.last_ts,
               h.hook_id, h.key, h.params, h.enabled, h.connection_name, cn.connector_type
        FROM wh_series s JOIN wh_hooks h USING (hook_id)
        JOIN wh_connections cn ON cn.connection_name = h.connection_name
    """).fetchall()


def _measured_growth(c, ids: list[int]) -> dict[int, float]:
    """Rows/year from the last 365 days of timestamps, scaled for young streams.
    Only for `ids` (streams whose connector gives no nominal rate)."""
    out: dict[int, float] = {}
    if not ids:
        return out
    for store in ('ohlcv', 'values', 'options'):
        for r in c.execute(f"""
            SELECT s.series_id, count(*) AS n,
                   GREATEST(30, LEAST(365, EXTRACT(EPOCH FROM now() - s.first_ts) / 86400)) AS days
            FROM {TABLES[store]} t JOIN wh_series s USING (series_id)
            WHERE t.series_id = ANY(%s) AND t.ts > now() - interval '365 days'
            GROUP BY s.series_id, s.first_ts
        """, (ids,)):
            out[r['series_id']] = r['n'] * 365.0 / float(r['days'])
    for r in c.execute("""
        SELECT s.series_id, count(r.*) AS n,
               GREATEST(30, LEAST(365, EXTRACT(EPOCH FROM now() - s.created_at) / 86400)) AS days
        FROM wh_series s JOIN wh_records r ON r.hook_id = s.hook_id AND r.part = s.part
        WHERE s.store = 'json' AND s.series_id = ANY(%s)
          AND COALESCE(r.idx_time, r.fetched_at) > now() - interval '365 days'
        GROUP BY s.series_id, s.created_at
    """, (ids,)):
        out[r['series_id']] = r['n'] * 365.0 / float(r['days'])
    return out


def _nominal_growth(s: dict) -> float | None:
    try:
        cls = registry.get(s['connector_type'])
    except KeyError:
        return None
    fn = getattr(cls, 'growth_per_year', None)
    try:
        return fn(s['key'], s['params'] or {}) if fn else None
    except Exception:
        return None


def plan(daemon_settings: dict) -> dict:
    cfg = settings_of(daemon_settings, db_settings())
    horizon = float(cfg['horizon_years'])
    min_runway = float(cfg['min_runway_years'])
    budget = float(cfg['budget_gb']) * GB * (1.0 - float(cfg['headroom']))
    min_keep = int(cfg['min_keep_rows'])
    with pg.conn() as c:
        bpr = _bytes_per_row(c, cfg)
        db_bytes = c.execute('SELECT pg_database_size(current_database()) AS b').fetchone()['b']
        managed = sum(c.execute('SELECT pg_total_relation_size(%s::regclass) AS b', (t,)).fetchone()['b']
                      for t in TABLES.values())
        streams = _streams(c)
        # Hooks that haven't stored anything yet still count, at their nominal rate.
        for h in c.execute("""
            SELECT h.hook_id, h.key, h.params, h.enabled, h.connection_name, cn.connector_type
            FROM wh_hooks h JOIN wh_connections cn ON cn.connection_name = h.connection_name
            WHERE h.enabled AND NOT EXISTS (SELECT 1 FROM wh_series s WHERE s.hook_id = h.hook_id)
        """):
            if _nominal_growth(h) is not None:
                streams.append({**h, 'series_id': None, 'store': 'ohlcv' if h['key'].startswith('candles') else 'values',
                                'part': '', 'field': '', 'n_rows': 0, 'first_ts': None, 'last_ts': None})
        for s in streams:
            s['nominal'] = _nominal_growth(s) if s['enabled'] else 0.0
        measured = _measured_growth(c, [s['series_id'] for s in streams
                                        if s['nominal'] is None and s['series_id'] is not None])
    other = max(0, db_bytes - managed)          # site tables, seeds, catalog, ...

    trimmable = set(cfg.get('trimmable_rates') or [])
    for s in streams:
        # A disabled hook stops growing; its rows still count.
        s['trim_ok'] = (s.get('params') or {}).get('data_rate') in trimmable
        s['growth'] = s['nominal'] if s['nominal'] is not None else measured.get(s['series_id'], 0.0)
        s['projected'] = float(s['n_rows']) + s['growth'] * horizon
        s['bpr'] = bpr[s['store']]

    def size(k: float | None) -> float:
        return other + sum((s['projected'] if k is None or not s['trim_ok'] else min(s['projected'], k)) * s['bpr']
                           for s in streams)

    unlimited = size(None)
    over = False
    cuttable = [s for s in streams if s['trim_ok']]
    if unlimited <= budget or not streams:
        keep = None
    elif not cuttable or size(min_keep) > budget:
        keep, over = (min_keep if cuttable else None), True     # protected history alone is over: never cut it
    else:
        lo, hi = min_keep, int(max(s['projected'] for s in cuttable))
        while lo < hi:                           # largest K that fits
            mid = (lo + hi + 1) // 2
            lo, hi = (mid, hi) if size(mid) <= budget else (lo, mid - 1)
        keep = lo

    by_conn: dict[str, dict] = {}
    for s in streams:
        b = by_conn.setdefault(s['connection_name'], {'streams': 0, 'rows_now': 0, 'rows_projected': 0,
                                                      'gb_projected': 0.0, 'gb_per_year': 0.0,
                                                      'trimmed_streams': 0})
        rows = s['projected'] if keep is None or not s['trim_ok'] else min(s['projected'], keep)
        b['streams'] += 1
        b['rows_now'] += int(s['n_rows'])
        b['rows_projected'] += int(rows)
        b['gb_projected'] += rows * s['bpr'] / GB
        if not (keep is not None and s['trim_ok'] and float(s['n_rows']) >= keep):
            b['gb_per_year'] += s['growth'] * s['bpr'] / GB
        b['trimmed_streams'] += int(keep is not None and s['trim_ok'] and s['projected'] > keep)
    for b in by_conn.values():
        b['gb_projected'] = round(b['gb_projected'], 3)
        b['gb_per_year'] = round(b['gb_per_year'], 3)

    lite = [(float(s['n_rows']), float(s['growth']), float(s['bpr']), bool(s['trim_ok'])) for s in streams]
    runway = runway_years(other, lite, keep, budget)
    warning = warning_for(runway, min_runway)

    return {
        'computed_at': datetime.now(timezone.utc).isoformat(timespec='seconds'),
        'budget_gb': cfg['budget_gb'], 'usable_gb': round(budget / GB, 2), 'horizon_years': horizon,
        'keep_rows': keep, 'min_keep_rows': min_keep, 'over_budget': over,
        'runway_years': runway, 'min_runway_years': min_runway,
        'low_runway': warning is not None, 'warning': warning,
        'gb_per_year': round(sum(b['gb_per_year'] for b in by_conn.values()), 3),
        'db_gb_now': round(db_bytes / GB, 3), 'other_gb': round(other / GB, 3),
        'projected_gb': round(size(keep) / GB, 3), 'projected_gb_if_unlimited': round(unlimited / GB, 3),
        'bytes_per_row': {k: round(v) for k, v in bpr.items()},
        'streams': len(streams), 'protected_streams': len(streams) - len(cuttable),
        'trimmable_rates': sorted(trimmable), 'by_connection': by_conn,
        '_lite': lite, '_other': other, '_budget': budget, '_bpr': bpr,
        '_cut_ids': [s['series_id'] for s in cuttable if s['series_id'] is not None],
        '_trim': [(s['series_id'], s['store'], s['hook_id'], s['part']) for s in cuttable
                  if keep is not None and s['n_rows'] > keep],
    }


def prune(p: dict, log=print) -> int:
    """Delete rows beyond the plan's keep_rows, oldest first. Returns rows deleted."""
    keep = p['keep_rows']
    deleted = 0
    with pg.conn() as c:
        # only trimmable streams carry the cap; protected ones keep all history (NULL)
        c.execute('UPDATE wh_series SET keep_rows = NULL')
        if keep is not None and p.get('_cut_ids'):
            c.execute('UPDATE wh_series SET keep_rows = %s WHERE series_id = ANY(%s)', (keep, p['_cut_ids']))
    if keep is None:
        return 0
    off = keep - 1
    for sid, store, hook_id, part in p['_trim']:
        with pg.conn() as c:
            if store in ('ohlcv', 'values', 'options'):          # options: keep_rows counts strike rows
                t = TABLES[store]
                n = c.execute(f"""
                    DELETE FROM {t} WHERE series_id = %s AND ts <
                      (SELECT ts FROM {t} WHERE series_id = %s ORDER BY ts DESC OFFSET %s LIMIT 1)
                """, (sid, sid, off)).rowcount
                c.execute(f"""
                    UPDATE wh_series SET n_rows = (SELECT count(*) FROM {t} WHERE series_id = %s),
                           first_ts = (SELECT min(ts) FROM {t} WHERE series_id = %s)
                    WHERE series_id = %s
                """, (sid, sid, sid))
            else:
                n = c.execute("""
                    DELETE FROM wh_records WHERE hook_id = %s AND part = %s AND COALESCE(idx_time, fetched_at) <
                      (SELECT COALESCE(idx_time, fetched_at) AS t FROM wh_records
                       WHERE hook_id = %s AND part = %s ORDER BY t DESC OFFSET %s LIMIT 1)
                """, (hook_id, part, hook_id, part, off)).rowcount
                c.execute("""
                    UPDATE wh_series SET n_rows = (SELECT count(*) FROM wh_records WHERE hook_id = %s AND part = %s)
                    WHERE series_id = %s
                """, (hook_id, part, sid))
        deleted += n
    if deleted:
        log(f'storage: pruned {deleted} rows beyond keep_rows={keep} in {len(p["_trim"])} streams')
    return deleted


def public(p: dict) -> dict:
    return {k: v for k, v in p.items() if not k.startswith('_')}
