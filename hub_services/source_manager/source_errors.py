"""The source manager's error log for data-contract violations.

Every violation — a key that ends in something other than a Series/DataFrame,
missing or unsorted time, a missing/bad declared path, an overlapping path — is
written to the wh_source_errors table (shown on the site) and appended to
source_manager/source_errors.log. A hook that keeps failing the same way is
recorded once per REPEAT_SECONDS, not on every run.
"""
from __future__ import annotations

import os
import threading
import time
from datetime import datetime, timezone

from hub_services.common import pg

LOG_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'source_errors.log')
MAX_LOG_BYTES = 5 * 1024 * 1024
REPEAT_SECONDS = 3600

_lock = threading.Lock()
_last: dict[tuple, float] = {}


def flag(stage: str, problems: list[tuple[str, str]], connection: str | None = None,
         hook_id: str | None = None) -> None:
    """Record violations [(data_path, problem), ...] from `stage` (connection | dry_run | run)."""
    if not problems:
        return
    key = (stage, connection, hook_id, tuple(problems))
    now = time.time()
    with _lock:
        if now - _last.get(key, 0.0) < REPEAT_SECONDS:
            return
        _last[key] = now
        stamp = datetime.now(timezone.utc).isoformat(timespec='seconds')
        try:
            if os.path.exists(LOG_PATH) and os.path.getsize(LOG_PATH) > MAX_LOG_BYTES:
                os.replace(LOG_PATH, LOG_PATH + '.1')
            with open(LOG_PATH, 'a', encoding='utf-8') as f:
                for path, problem in problems:
                    f.write(f'{stamp}  {stage:<10} {connection or "-"}  {hook_id or "-"}  {path}  {problem}\n')
        except OSError:
            pass
    try:
        with pg.conn() as c:
            for path, problem in problems:
                c.execute("""INSERT INTO wh_source_errors (connection_name, hook_id, stage, data_path, problem)
                             VALUES (%s, %s, %s, %s, %s)""", (connection, hook_id, stage, path, problem[:2000]))
    except Exception:
        pass


def recent(limit: int = 100) -> list[dict]:
    with pg.conn() as c:
        return c.execute('SELECT * FROM wh_source_errors ORDER BY at DESC LIMIT %s', (limit,)).fetchall()
