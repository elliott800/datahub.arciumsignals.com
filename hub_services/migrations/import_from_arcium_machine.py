"""One-time move of the machine-side warehouse (arcium_machine, tables
{machine}__warehouse__*) into the hub (arcium_hub, wh_* tables).

Idempotent: re-running inserts nothing new (ON CONFLICT DO NOTHING).

    python hub_services/migrations/import_from_arcium_machine.py [--machine-db-url URL] [--owner USER]
"""
from __future__ import annotations

import argparse
import json
import os
import sys

_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if _ROOT not in sys.path:
    sys.path.insert(0, _ROOT)

import psycopg  # noqa: E402
from psycopg.rows import dict_row  # noqa: E402

from hub_services.common import paths, pg  # noqa: E402


def machine_db_url() -> tuple[str, str]:
    ms = paths.load_json(os.path.join(paths.CONTROLLER_DIR, 'controller', 'machine.settings'), {}) or {}
    c = ms.get('catalog_pg') or {}
    url = (f"postgresql://{c.get('user', 'admin')}:{c.get('password', 'admin')}@"
           f"{c.get('host', 'localhost')}:{c.get('port', 5432)}/{c.get('database', 'arcium_machine')}")
    return url, ms.get('machine_name') or 'arcium_machine'


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument('--machine-db-url')
    ap.add_argument('--owner', default='elliotthamilton800', help='owner for migrated seeds')
    a = ap.parse_args()
    src_url, machine = machine_db_url()
    src_url = a.machine_db_url or src_url
    mt = lambda t: f'"{machine}__warehouse__{t}"'

    pg.ensure_schema()
    with psycopg.connect(src_url, row_factory=dict_row) as src, pg.conn() as dst:
        # connections — credentials now come from hub.settings
        for r in src.execute(f'SELECT * FROM {mt("connections")}').fetchall():
            ref = r['credentials_ref'].replace('machine.settings:', 'hub.settings:')
            dst.execute("""
                INSERT INTO wh_connections (connection_name, connector_type, credentials_ref, enabled, created_at, updated_at)
                VALUES (%s,%s,%s,%s,%s,%s) ON CONFLICT (connection_name) DO NOTHING
            """, (r['connection_name'], r['connector_type'], ref, r['enabled'], r['created_at'], r['updated_at']))

        hooks = src.execute(f'SELECT * FROM {mt("hooks")}').fetchall()
        for h in hooks:
            dst.execute("""
                INSERT INTO wh_hooks (hook_id, connection_name, key, params, output_kind, mode, interval_seconds,
                                      enabled, submitted_by, next_run_at, last_run_at, last_status, last_error,
                                      last_rows, created_at, updated_at)
                VALUES (%s,%s,%s,%s::jsonb,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                ON CONFLICT (hook_id) DO NOTHING
            """, (h['hook_id'], h['connection_name'], h['key'], json.dumps(h['params']), h['output_kind'],
                  h['mode'], h['interval_seconds'], h['enabled'], h['submitted_by'], h['next_run_at'],
                  h['last_run_at'], h['last_status'], h['last_error'], h['last_rows'], h['created_at'],
                  h['updated_at']))
        dst.commit()

        # records — stream through a temp table, then insert without duplicates
        dst.execute('CREATE TEMP TABLE _rec (LIKE wh_records INCLUDING DEFAULTS) ON COMMIT DROP')
        cols = 'hook_id, part, run_key, idx, idx_time, data, fetched_at'
        with src.cursor().copy(f'COPY (SELECT {cols} FROM {mt("records")}) TO STDOUT') as out, \
                dst.cursor().copy(f'COPY _rec ({cols}) FROM STDIN') as into:
            for chunk in out:
                into.write(chunk)
        moved = dst.execute(f'INSERT INTO wh_records ({cols}) SELECT {cols} FROM _rec '
                            f'ON CONFLICT DO NOTHING RETURNING 1').rowcount
        dst.commit()

        seeds = 0
        for s in src.execute(f'SELECT * FROM {mt("seeds")} ORDER BY seed_name, version').fetchall():
            n = dst.execute("""
                INSERT INTO wh_seeds (owner_username, seed_name, version, description, header, bundle, bundle_hash,
                                      source_hash, size_bytes, origin, deleted, created_at)
                VALUES (%s,%s,%s,%s,%s::jsonb,%s,%s,%s,%s,%s,%s,%s)
                ON CONFLICT DO NOTHING
            """, (a.owner, s['seed_name'], s['version'], s['description'], json.dumps(s['header']),
                  s['bundle'], s['bundle_hash'], s['source_hash'], s['size_bytes'], s['origin'],
                  s['deleted'], s['created_at'])).rowcount
            seeds += n
        dst.commit()

        counts = {}
        for name, sql_src, sql_dst in (
            ('connections', f'SELECT count(*) n FROM {mt("connections")}', 'SELECT count(*) n FROM wh_connections'),
            ('hooks', f'SELECT count(*) n FROM {mt("hooks")}', 'SELECT count(*) n FROM wh_hooks'),
            ('records', f'SELECT count(*) n FROM {mt("records")}', 'SELECT count(*) n FROM wh_records'),
            ('seeds', f'SELECT count(*) n FROM {mt("seeds")}', 'SELECT count(*) n FROM wh_seeds'),
        ):
            counts[name] = (src.execute(sql_src).fetchone()['n'], dst.execute(sql_dst).fetchone()['n'])
    print(f'inserted this run: records={moved} seeds={seeds}')
    for name, (s, d) in counts.items():
        print(f'{name:12} machine={s:>9}  hub={d:>9}  {"OK" if d >= s else "MISSING"}')
    return 0 if all(d >= s for s, d in counts.values()) else 1


if __name__ == '__main__':
    raise SystemExit(main())
