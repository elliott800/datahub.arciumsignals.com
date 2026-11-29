"""Source catalog storage: connections and hooks.

Only the source_manager daemon (via validated commands) writes these tables.
"""
from __future__ import annotations

import hashlib
import itertools
import re
from datetime import datetime, timedelta, timezone

from hub_services.common import pg
from hub_services.common.pg import Jsonb
from hub_services.source_manager.rate_plan import ALL_DATA_RATES

MODES = ('update', 'record')


def _now() -> datetime:
    return datetime.now(timezone.utc)


def hook_id_for(connection: str, key: str, params: dict) -> str:
    parts = []
    for k in sorted(params):
        v = params[k]
        parts.append('+'.join(map(str, v)) if isinstance(v, (list, tuple)) else str(v))
    raw = '.'.join([connection, key] + parts)
    slug = re.sub(r'[^A-Za-z0-9_.+-]', '_', raw)
    if len(slug) > 120:
        slug = slug[:100] + '.' + hashlib.sha1(raw.encode()).hexdigest()[:12]
    return slug


def expand_grid(grid: dict) -> list[dict]:
    """{'instrument': [...], 'data_rate': '*'} -> one params dict per combination.
    'data_rate': '*' expands to the full rate ladder (M1 to M)."""
    axes = []
    for name, val in grid.items():
        if name == 'data_rate' and val == '*':
            val = list(ALL_DATA_RATES)
        axes.append([(name, v) for v in (val if isinstance(val, list) else [val])])
    return [dict(combo) for combo in itertools.product(*axes)]


# ── connections ──────────────────────────────────────────────────────────────

def upsert_connection(name: str, connector_type: str, credentials_ref: str, enabled: bool = True,
                      owner: str | None = None, origin: str = 'platform', seed_id: str | None = None,
                      seed_class: str | None = None, keys: dict | None = None,
                      path_prefix: str | None = None) -> None:
    with pg.conn() as c:
        c.execute(f"""
            INSERT INTO {pg.tbl('connections')} (connection_name, connector_type, credentials_ref, enabled,
                                                 owner_username, origin, seed_id, seed_class, keys, last_error,
                                                 path_prefix)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, NULL, %s)
            ON CONFLICT (connection_name) DO UPDATE SET
              connector_type = EXCLUDED.connector_type,
              credentials_ref = EXCLUDED.credentials_ref,
              enabled = EXCLUDED.enabled, owner_username = EXCLUDED.owner_username,
              origin = EXCLUDED.origin, seed_id = EXCLUDED.seed_id, seed_class = EXCLUDED.seed_class,
              keys = EXCLUDED.keys, last_error = NULL, path_prefix = EXCLUDED.path_prefix, updated_at = now()
        """, (name, connector_type, credentials_ref, enabled, owner, origin, seed_id, seed_class,
              Jsonb(keys or {}), path_prefix))


def path_prefix_for(row: dict) -> str:
    """Where a connection's keys mount: its explicit path_prefix, else
    users/<owner>/<connection> for private connections, else nothing (platform)."""
    if row.get('path_prefix'):
        return row['path_prefix']
    if row.get('owner_username'):
        return f"users/{row['owner_username']}/{row['connection_name']}"
    return ''


def path_conflict(data_path: str, hook_id: str) -> str | None:
    """Another hook whose data path equals, contains, or sits inside `data_path`."""
    with pg.conn() as c:
        r = c.execute(f"""
            SELECT hook_id, data_path FROM {pg.tbl('hooks')}
            WHERE hook_id <> %s AND data_path IS NOT NULL
              AND (data_path = %s OR starts_with(data_path, %s || '/') OR starts_with(%s, data_path || '/'))
            LIMIT 1
        """, (hook_id, data_path, data_path, data_path)).fetchone()
    return f"{r['hook_id']} ({r['data_path']})" if r else None


def set_data_path(hook_id: str, data_path: str) -> None:
    with pg.conn() as c:
        c.execute(f"UPDATE {pg.tbl('hooks')} SET data_path = %s WHERE hook_id = %s", (data_path, hook_id))


def set_connection_error(name: str, error: str | None) -> None:
    with pg.conn() as c:
        c.execute(f"UPDATE {pg.tbl('connections')} SET last_error = %s WHERE connection_name = %s", (error, name))


def get_connection(name: str) -> dict | None:
    with pg.conn() as c:
        return c.execute(f"SELECT * FROM {pg.tbl('connections')} WHERE connection_name=%s",
                         (name,)).fetchone()


def list_connections() -> list[dict]:
    with pg.conn() as c:
        return c.execute(f"SELECT * FROM {pg.tbl('connections')} ORDER BY connection_name").fetchall()


def remove_connection(name: str, cascade: bool) -> int:
    with pg.conn() as c:
        n = c.execute(f"SELECT count(*) AS n FROM {pg.tbl('hooks')} WHERE connection_name=%s",
                      (name,)).fetchone()['n']
        if n and not cascade:
            raise ValueError(f'connection {name!r} still has {n} hooks; pass cascade to remove them too')
        c.execute(f"DELETE FROM {pg.tbl('hooks')} WHERE connection_name=%s", (name,))
        c.execute(f"DELETE FROM {pg.tbl('connections')} WHERE connection_name=%s", (name,))
    return n


# ── hooks ────────────────────────────────────────────────────────────────────

def get_hook(hook_id: str) -> dict | None:
    with pg.conn() as c:
        return c.execute(f"SELECT * FROM {pg.tbl('hooks')} WHERE hook_id=%s", (hook_id,)).fetchone()


def list_hooks(connection: str | None = None) -> list[dict]:
    sql = f"SELECT * FROM {pg.tbl('hooks')}"
    args: tuple = ()
    if connection:
        sql += " WHERE connection_name=%s"
        args = (connection,)
    with pg.conn() as c:
        return c.execute(sql + " ORDER BY hook_id", args).fetchall()


def upsert_hook(hook_id: str, connection: str, key: str, params: dict, output_kind: str,
                mode: str, interval_seconds: int, enabled: bool, submitted_by: str,
                first_run_delay: float = 0.0, data_path: str | None = None) -> None:
    from hub_services.common import bots
    next_run = _now() + timedelta(seconds=first_run_delay)
    bot = bots.job_bot(connection, key, submitted_by)[0]
    with pg.conn() as c:
        c.execute(f"""
            INSERT INTO {pg.tbl('hooks')}
              (hook_id, connection_name, key, params, output_kind, mode, interval_seconds,
               enabled, submitted_by, next_run_at, data_path, bot)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
            ON CONFLICT (hook_id) DO UPDATE SET
              output_kind = EXCLUDED.output_kind, mode = EXCLUDED.mode,
              interval_seconds = EXCLUDED.interval_seconds, enabled = EXCLUDED.enabled,
              submitted_by = EXCLUDED.submitted_by, data_path = EXCLUDED.data_path, bot = EXCLUDED.bot,
              updated_at = now()
        """, (hook_id, connection, key, Jsonb(params), output_kind, mode, interval_seconds,
              enabled, submitted_by, next_run, data_path, bot))


def rename_hook(hook_id: str, new_key: str) -> str | None:
    """Move a hook, with everything stored under it, to a renamed key of its connector
    (see SourceConnector.renamed_key). One transaction. Returns the new hook_id, or None
    when the old hook is gone or a hook with the new id already exists."""
    hooks = pg.tbl('hooks')
    with pg.conn() as c:
        old = c.execute(f"SELECT * FROM {hooks} WHERE hook_id=%s FOR UPDATE", (hook_id,)).fetchone()
        if not old:
            return None
        new_id = hook_id_for(old['connection_name'], new_key, old['params'])
        if c.execute(f"SELECT 1 FROM {hooks} WHERE hook_id=%s", (new_id,)).fetchone():
            return None
        cols = [r['column_name'] for r in c.execute(
            "SELECT column_name FROM information_schema.columns WHERE table_name = 'wh_hooks' "
            "AND table_schema = current_schema() ORDER BY ordinal_position").fetchall()]
        # data_path is unique: free it on the old row before the new row takes it.
        c.execute(f"UPDATE {hooks} SET data_path = NULL WHERE hook_id=%s", (hook_id,))
        vals = {**old, 'hook_id': new_id, 'key': new_key, 'params': Jsonb(old['params']), 'updated_at': _now()}
        c.execute(f"INSERT INTO {hooks} ({', '.join(cols)}) VALUES ({', '.join(['%s'] * len(cols))})",
                  [vals[col] for col in cols])
        for table in ('records', 'series', 'hook_subscriptions', 'source_errors'):
            c.execute(f"UPDATE {pg.tbl(table)} SET hook_id=%s WHERE hook_id=%s", (new_id, hook_id))
        c.execute(f"DELETE FROM {hooks} WHERE hook_id=%s", (hook_id,))
    return new_id


def remove_hook(hook_id: str) -> bool:
    with pg.conn() as c:
        return bool(c.execute(f"DELETE FROM {pg.tbl('hooks')} WHERE hook_id=%s RETURNING 1",
                              (hook_id,)).fetchone())


def set_enabled(hook_id: str, enabled: bool) -> bool:
    with pg.conn() as c:
        return bool(c.execute(f"""
            UPDATE {pg.tbl('hooks')} SET enabled=%s, updated_at=now(),
                   next_run_at = CASE WHEN %s THEN now() ELSE next_run_at END
            WHERE hook_id=%s RETURNING 1
        """, (enabled, enabled, hook_id)).fetchone())


def run_now(hook_id: str) -> bool:
    with pg.conn() as c:
        return bool(c.execute(f"UPDATE {pg.tbl('hooks')} SET next_run_at=now() WHERE hook_id=%s RETURNING 1",
                              (hook_id,)).fetchone())


def due_hooks(force: bool = False) -> list[dict]:
    """Due hooks, ones that have run before first: their updates and retries are single quick
    requests, while a first run backfills full history. Otherwise a large backfill (thousands of
    new watchlist hooks) holds every retry and update of that connection until it finishes."""
    where = ("h.enabled AND c.enabled AND NOT EXISTS (SELECT 1 FROM wh_bots b WHERE b.name = h.bot AND NOT b.enabled)"
             + ("" if force else " AND h.next_run_at <= now()"))      # a bot switched off holds its jobs
    with pg.conn() as c:
        return c.execute(f"""
            SELECT h.* FROM {pg.tbl('hooks')} h
            JOIN {pg.tbl('connections')} c USING (connection_name)
            WHERE {where}
            ORDER BY (h.last_run_at IS NULL), h.next_run_at NULLS FIRST
        """).fetchall()


TRANSIENT_ERROR = re.compile(r'No such file|FileNotFound|timed? ?out|Timeout|Connection|Temporar|\b429\b|TOO_MANY|'
                             r'(?:status|webull)\W{0,3}5\d\d|INTERNAL_ERROR|Service Unavailable|Bad Gateway', re.I)
RETRY_SECONDS = 900


def mark_run(hook_id: str, status: str, error: str | None, rows: int, interval_seconds: int) -> None:
    """Record a run. A failure that looks temporary (a file mid-deploy, a timeout, a 429 or 5xx)
    is tried again in RETRY_SECONDS instead of waiting the hook's whole interval."""
    if status == 'error' and error and TRANSIENT_ERROR.search(error):
        interval_seconds = min(interval_seconds, RETRY_SECONDS)
    with pg.conn() as c:
        c.execute(f"""
            UPDATE {pg.tbl('hooks')} SET last_run_at = now(), last_status = %s, last_error = %s,
                   last_rows = %s, next_run_at = now() + make_interval(secs => %s)
            WHERE hook_id = %s
        """, (status, error, rows, interval_seconds, hook_id))


def status_counts() -> dict:
    with pg.conn() as c:
        row = c.execute(f"""
            SELECT count(*) FILTER (WHERE enabled) AS enabled,
                   count(*) FILTER (WHERE enabled AND last_status = 'error') AS error,
                   count(*) FILTER (WHERE enabled AND last_status = 'invalid_output') AS invalid
            FROM {pg.tbl('hooks')}
        """).fetchone()
        n_conn = c.execute(f"SELECT count(*) AS n FROM {pg.tbl('connections')} WHERE enabled").fetchone()['n']
    return {'connections': n_conn, 'hooks_enabled': row['enabled'],
            'hooks_error': row['error'], 'hooks_invalid': row['invalid']}


# ── subscriptions: hooks are shared; a hook runs while anyone subscribes ─────

PLATFORM = '__platform__'


def subscribe(username: str, hook_id: str) -> None:
    with pg.conn() as c:
        c.execute(f"INSERT INTO {pg.tbl('hook_subscriptions')} (username, hook_id) VALUES (%s, %s) "
                  f"ON CONFLICT DO NOTHING", (username, hook_id))
        c.execute(f"""UPDATE {pg.tbl('hooks')} SET enabled = true,
                         next_run_at = CASE WHEN enabled THEN next_run_at ELSE now() END, updated_at = now()
                      WHERE hook_id = %s""", (hook_id,))


def unsubscribe(username: str, hook_id: str) -> dict:
    """Remove a subscription; a hook nobody subscribes to stops running (its data is kept)."""
    with pg.conn() as c:
        removed = c.execute(f"DELETE FROM {pg.tbl('hook_subscriptions')} WHERE username = %s AND hook_id = %s "
                            f"RETURNING 1", (username, hook_id)).rowcount
        left = c.execute(f"SELECT count(*) AS n FROM {pg.tbl('hook_subscriptions')} WHERE hook_id = %s",
                         (hook_id,)).fetchone()['n']
        if left == 0:
            c.execute(f"UPDATE {pg.tbl('hooks')} SET enabled = false, updated_at = now() WHERE hook_id = %s", (hook_id,))
    return {'removed': bool(removed), 'subscribers_left': left, 'hook_running': left > 0}
