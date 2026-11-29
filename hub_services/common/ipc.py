"""Warehouse <-> heartbeat IPC over Postgres.

process_state:   one row per (machine, process) — liveness + summary, read by heartbeat.
process_control: a narrow command queue each warehouse process polls; anyone
                 (heartbeat, website, CLI) signals a process by inserting a row.
"""
from __future__ import annotations

import json
import os
import time
from datetime import datetime, timezone

from hub_services.common import pg
from hub_services.common.pg import Jsonb

STALE_AFTER_SECONDS = 120


def _now() -> datetime:
    return datetime.now(timezone.utc)


def write_state(process_name: str, *, status: str = 'running', started: bool = False,
                paused: bool = False, summary: dict | None = None, last_error: str | None = None) -> None:
    st = pg.tbl('process_state')
    with pg.conn() as c:
        c.execute(f"""
            INSERT INTO {st} (machine_name, process_name, pid, started_at, last_tick_at,
                              status, paused, tick_count, summary, last_error)
            VALUES (%s, %s, %s, now(), now(), %s, %s, 0, %s, %s)
            ON CONFLICT (machine_name, process_name) DO UPDATE SET
              pid          = EXCLUDED.pid,
              started_at   = CASE WHEN %s THEN now() ELSE {st}.started_at END,
              tick_count   = CASE WHEN %s THEN 0 ELSE {st}.tick_count END,
              last_tick_at = now(),
              status       = EXCLUDED.status,
              paused       = EXCLUDED.paused,
              summary      = EXCLUDED.summary,
              last_error   = EXCLUDED.last_error
        """, (pg.MACHINE_NAME, process_name, os.getpid(), status, paused,
              Jsonb(summary or {}), last_error, started, started))


def touch_state(process_name: str, *, paused: bool, summary: dict, last_error: str | None) -> None:
    st = pg.tbl('process_state')
    with pg.conn() as c:
        c.execute(f"""
            UPDATE {st} SET last_tick_at = now(), tick_count = tick_count + 1,
                   paused = %s, status = %s, summary = %s, last_error = %s
            WHERE machine_name = %s AND process_name = %s
        """, (paused, 'paused' if paused else 'running', Jsonb(summary), last_error,
              pg.MACHINE_NAME, process_name))


def read_state(process_name: str) -> dict | None:
    with pg.conn() as c:
        return c.execute(
            f"SELECT * FROM {pg.tbl('process_state')} WHERE machine_name=%s AND process_name=%s",
            (pg.MACHINE_NAME, process_name),
        ).fetchone()


def is_alive(process_name: str) -> bool:
    row = read_state(process_name)
    if not row or row['status'] not in ('running', 'paused') or not row['last_tick_at']:
        return False
    return (_now() - row['last_tick_at']).total_seconds() < 30


def submit(process_name: str, command: str, args: dict | None = None,
           requested_by: str = 'manual') -> int:
    with pg.conn() as c:
        row = c.execute(f"""
            INSERT INTO {pg.tbl('process_control')}
              (machine_name, process_name, command, args, requested_by)
            VALUES (%s, %s, %s, %s, %s) RETURNING id
        """, (pg.MACHINE_NAME, process_name, command, Jsonb(args or {}), requested_by)).fetchone()
    return row['id']


def claim_pending(process_name: str, limit: int = 20) -> list[dict]:
    pc = pg.tbl('process_control')
    with pg.conn() as c:
        return c.execute(f"""
            UPDATE {pc} SET status = 'claimed', claimed_at = now()
            WHERE id IN (
              SELECT id FROM {pc}
              WHERE machine_name = %s AND process_name = %s AND status = 'pending'
              ORDER BY created_at LIMIT %s
              FOR UPDATE SKIP LOCKED)
            RETURNING *
        """, (pg.MACHINE_NAME, process_name, limit)).fetchall()


def claim_one(control_id: int) -> dict | None:
    with pg.conn() as c:
        return c.execute(f"""
            UPDATE {pg.tbl('process_control')} SET status = 'claimed', claimed_at = now()
            WHERE id = %s AND status = 'pending' RETURNING *
        """, (control_id,)).fetchone()


def _dumps(obj) -> str:
    return json.dumps(obj, default=str)


def complete(control_id: int, ok: bool, result: dict) -> None:
    with pg.conn() as c:
        c.execute(f"""
            UPDATE {pg.tbl('process_control')}
            SET status = %s, result = %s, completed_at = now() WHERE id = %s
        """, ('done' if ok else 'failed', Jsonb(result, dumps=_dumps), control_id))


def get_control(control_id: int) -> dict | None:
    with pg.conn() as c:
        return c.execute(f"SELECT * FROM {pg.tbl('process_control')} WHERE id=%s", (control_id,)).fetchone()


def wait_for(control_id: int, timeout: float) -> dict | None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        row = get_control(control_id)
        if row and row['status'] in ('done', 'failed'):
            return row
        time.sleep(0.5)
    return get_control(control_id)
