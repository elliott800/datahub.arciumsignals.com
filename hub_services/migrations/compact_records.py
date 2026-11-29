"""One-time: move time-indexed numeric rows out of wh_records (JSON) into the
compact stores (wh_ohlcv / wh_values), register every stream in wh_series,
then VACUUM FULL wh_records to hand the space back to the OS.

Stop source_manager first. Safe to re-run: moved rows are
deleted from wh_records only after they are in the new table.

    python hub_services/migrations/compact_records.py [--dry-run]
"""
from __future__ import annotations

import argparse
import os
import sys

_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if _ROOT not in sys.path:
    sys.path.insert(0, _ROOT)

import psycopg  # noqa: E402

from hub_services.common import paths, pg  # noqa: E402
from hub_services.source_manager import records_store as rs  # noqa: E402

OHLCV_SQL = """
    INSERT INTO wh_ohlcv (series_id, ts, open, high, low, close, volume)
    SELECT %s, idx_time, (data->>'open')::float8, (data->>'high')::float8, (data->>'low')::float8,
           (data->>'close')::float8, (data->>'volume')::float8
    FROM wh_records WHERE hook_id = %s AND part = %s AND run_key = '' AND idx_time IS NOT NULL
    ON CONFLICT DO NOTHING
"""
VALUES_SQL = """
    INSERT INTO wh_values (series_id, ts, value)
    SELECT %s, idx_time, (data->>%s)::float8
    FROM wh_records WHERE hook_id = %s AND part = %s AND run_key = '' AND idx_time IS NOT NULL AND data ? %s
    ON CONFLICT DO NOTHING
"""


def _sizes(c) -> str:
    r = c.execute("SELECT pg_size_pretty(pg_total_relation_size('wh_records')) AS rec, "
                  "pg_size_pretty(pg_total_relation_size('wh_ohlcv')) AS ohlcv, "
                  "pg_size_pretty(pg_total_relation_size('wh_values')) AS vals, "
                  "pg_size_pretty(pg_database_size(current_database())) AS db").fetchone()
    return f"records {r['rec']}  ohlcv {r['ohlcv']}  values {r['vals']}  database {r['db']}"


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument('--dry-run', action='store_true')
    args = ap.parse_args()
    pg.ensure_schema()
    with pg.conn() as c:
        print('before:', _sizes(c))
        groups = c.execute("""SELECT hook_id, part, count(*) AS n FROM wh_records
                              WHERE run_key = '' GROUP BY 1, 2 ORDER BY 1, 2""").fetchall()
    moved = kept = 0
    for g in groups:
        hook_id, part = g['hook_id'], g['part']
        with pg.conn() as c:
            sample = c.execute("""SELECT part, idx, idx_time, data FROM wh_records
                                  WHERE hook_id = %s AND part = %s AND run_key = ''""", (hook_id, part)).fetchall()
            rows = [(r['part'], r['idx'], r['idx_time'], r['data']) for r in sample]
            store = rs.store_for(rows, '')
            if args.dry_run:
                print(f'{hook_id} [{part}] {len(rows)} rows -> {store}')
                continue
            if store == 'ohlcv':
                sid = rs.series_id(c, hook_id, part, '', 'ohlcv')
                c.execute(OHLCV_SQL, (sid, hook_id, part))
                sids = [(sid, 'wh_ohlcv')]
            elif store == 'values':
                fields = sorted(set().union(*(r[3].keys() for r in rows)))
                sids = []
                for f in fields:
                    sid = rs.series_id(c, hook_id, part, f, 'values')
                    c.execute(VALUES_SQL, (sid, f, hook_id, part, f))
                    sids.append((sid, 'wh_values'))
            else:
                sid = rs.series_id(c, hook_id, part, '', 'json')
                c.execute("""UPDATE wh_series SET n_rows = %s,
                               first_ts = (SELECT min(COALESCE(idx_time, fetched_at)) FROM wh_records WHERE hook_id=%s AND part=%s),
                               last_ts  = (SELECT max(COALESCE(idx_time, fetched_at)) FROM wh_records WHERE hook_id=%s AND part=%s)
                             WHERE series_id = %s""", (len(rows), hook_id, part, hook_id, part, sid))
                kept += len(rows)
                continue
            for sid, table in sids:
                c.execute(f"""UPDATE wh_series SET n_rows = x.n, first_ts = x.f, last_ts = x.l
                              FROM (SELECT count(*) n, min(ts) f, max(ts) l FROM {table} WHERE series_id = %s) x
                              WHERE series_id = %s""", (sid, sid))
            c.execute("DELETE FROM wh_records WHERE hook_id = %s AND part = %s AND run_key = ''", (hook_id, part))
            moved += len(rows)
    print(f'moved {moved} rows to typed stores; {kept} rows stay as JSON')
    if args.dry_run:
        return
    with psycopg.connect(paths.database_url(), autocommit=True) as c:
        print('VACUUM FULL wh_records ...')
        c.execute('VACUUM FULL wh_records')
        c.execute('ANALYZE wh_ohlcv')
        c.execute('ANALYZE wh_values')
        c.execute('ANALYZE wh_series')
    with pg.conn() as c:
        print('after: ', _sizes(c))


if __name__ == '__main__':
    main()
