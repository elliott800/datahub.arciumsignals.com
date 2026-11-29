"""Seed store: immutable, hash-deduplicated versions per (owner, seed name)."""
from __future__ import annotations

from hub_services.common import pg
from hub_services.common.pg import Jsonb
from hub_services.seed_warehouse.bundle import Bundle

_SUMMARY_COLS = ('id, owner_username, seed_name, version, description, header, bundle_hash, '
                 'source_hash, size_bytes, origin, deleted, created_at')


def put_version(owner: str, name: str, bundle: Bundle, origin: str,
                description: str | None = None, source_hash: str | None = None) -> tuple[str, int, bool]:
    """Store bundle as the next version of owner/name. Identical bytes are a
    no-op. Returns (seed_id, version, created)."""
    t = pg.tbl('seeds')
    with pg.conn() as c:
        c.execute('SELECT pg_advisory_xact_lock(hashtext(%s))', (f'seed:{owner}/{name}',))
        existing = c.execute(
            f'SELECT id, version FROM {t} WHERE owner_username=%s AND seed_name=%s AND bundle_hash=%s',
            (owner, name, bundle.bundle_hash)).fetchone()
        if existing:
            if source_hash:
                c.execute(f'UPDATE {t} SET source_hash = COALESCE(source_hash, %s) WHERE id = %s',
                          (source_hash, existing['id']))
            return str(existing['id']), existing['version'], False
        nxt = c.execute(f'SELECT COALESCE(MAX(version), 0) + 1 AS v FROM {t} WHERE owner_username=%s AND seed_name=%s',
                        (owner, name)).fetchone()['v']
        row = c.execute(f"""
            INSERT INTO {t} (owner_username, seed_name, version, description, header, bundle,
                             bundle_hash, source_hash, size_bytes, origin)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) RETURNING id
        """, (owner, name, nxt, description or bundle.header.get('description'), Jsonb(bundle.header),
              bundle.data, bundle.bundle_hash, source_hash, bundle.size, origin)).fetchone()
    return str(row['id']), nxt, True


def get(owner: str, name: str, version: int | None = None, include_deleted: bool = False) -> dict | None:
    where = 'owner_username=%s AND seed_name=%s' + ('' if include_deleted else ' AND NOT deleted')
    args: list = [owner, name]
    if version is not None:
        where += ' AND version=%s'
        args.append(int(version))
    with pg.conn() as c:
        return c.execute(f'SELECT * FROM {pg.tbl("seeds")} WHERE {where} ORDER BY version DESC LIMIT 1',
                         args).fetchone()


def list_seeds(owner: str | None = None, include_deleted: bool = False) -> list[dict]:
    t = pg.tbl('seeds')
    conds, args = [], []
    if owner:
        conds.append('owner_username = %s')
        args.append(owner)
    if not include_deleted:
        conds.append('NOT deleted')
    where = ('WHERE ' + ' AND '.join(conds)) if conds else ''
    with pg.conn() as c:
        return c.execute(f"""
            SELECT DISTINCT ON (owner_username, seed_name) {_SUMMARY_COLS},
                   (SELECT count(*) FROM {t} v
                     WHERE v.owner_username = s.owner_username AND v.seed_name = s.seed_name) AS versions
            FROM {t} s {where}
            ORDER BY owner_username, seed_name, version DESC
        """, args).fetchall()


def versions(owner: str, name: str) -> list[dict]:
    with pg.conn() as c:
        return c.execute(f'SELECT {_SUMMARY_COLS} FROM {pg.tbl("seeds")} '
                         f'WHERE owner_username=%s AND seed_name=%s ORDER BY version', (owner, name)).fetchall()


def soft_delete(owner: str, name: str) -> int:
    with pg.conn() as c:
        return len(c.execute(f'UPDATE {pg.tbl("seeds")} SET deleted=true '
                             f'WHERE owner_username=%s AND seed_name=%s RETURNING 1', (owner, name)).fetchall())


def purge(owner: str, name: str, version: int | None = None) -> int:
    sql = f'DELETE FROM {pg.tbl("seeds")} WHERE owner_username=%s AND seed_name=%s'
    args: list = [owner, name]
    if version is not None:
        sql += ' AND version=%s'
        args.append(int(version))
    with pg.conn() as c:
        return len(c.execute(sql + ' RETURNING 1', args).fetchall())


# ── uploads (site / machine) awaiting validation ─────────────────────────────

def claim_pending_uploads(limit: int = 10) -> list[dict]:
    t = pg.tbl('seed_uploads')
    with pg.conn() as c:
        return c.execute(f"""
            UPDATE {t} SET status = 'processing'
            WHERE id IN (SELECT id FROM {t} WHERE status = 'pending'
                         ORDER BY created_at LIMIT %s FOR UPDATE SKIP LOCKED)
            RETURNING *
        """, (limit,)).fetchall()


def finish_upload(upload_id, status: str, seed_id: str | None = None, reason: str | None = None) -> None:
    with pg.conn() as c:
        c.execute(f"""
            UPDATE {pg.tbl('seed_uploads')}
            SET status = %s, seed_id = %s, reject_reason = %s, processed_at = now()
            WHERE id = %s
        """, (status, seed_id, reason, upload_id))


def requeue_stuck_uploads() -> int:
    """Uploads left 'processing' by a crash go back to pending."""
    with pg.conn() as c:
        return len(c.execute(f"""
            UPDATE {pg.tbl('seed_uploads')} SET status = 'pending'
            WHERE status = 'processing' AND created_at < now() - interval '10 minutes'
            RETURNING 1
        """).fetchall())


def stats() -> dict:
    with pg.conn() as c:
        r = c.execute(f"""
            SELECT count(DISTINCT (owner_username, seed_name)) FILTER (WHERE NOT deleted) AS seeds,
                   count(*) AS versions
            FROM {pg.tbl('seeds')}
        """).fetchone()
        u = c.execute(f"""
            SELECT count(*) FILTER (WHERE status = 'pending') AS pending,
                   count(*) FILTER (WHERE status = 'rejected') AS rejected
            FROM {pg.tbl('seed_uploads')}
        """).fetchone()
    return {'seeds': r['seeds'], 'versions': r['versions'],
            'uploads_pending': u['pending'], 'uploads_rejected': u['rejected']}
