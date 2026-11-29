"""Connector type 'seed': a data source whose code comes from a user's seed
(package/primary/source_apis/*, a SourceApiConnector subclass).

The seed code runs in its own process (seed_worker.py), never inside
source_manager and never with database access. Exposes key 'candles' through
the seed class's get_candle_history().
"""
from __future__ import annotations

import io
import os
import queue
import shutil
import subprocess
import sys
import threading
from datetime import datetime, timezone

import pandas as pd

from hub_services.common import paths, pg
from hub_services.source_manager.broker.base import KeySpec, SourceConnector
from hub_services.source_manager.rate_plan import ALL_DATA_RATES, default_interval_seconds, periods_needed

WORKER = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), 'seed_worker.py')
CACHE_DIR = os.path.join(paths.HUB_DIR, '.seed_cache')
MAX_COUNT = 5000
REQUEST_TIMEOUT = 120


def seed_root(seed_id: str) -> str:
    """Extract a seed version once into the cache; returns the dir holding `seed/`."""
    root = os.path.join(CACHE_DIR, str(seed_id))
    if os.path.isdir(os.path.join(root, 'seed')):
        return root
    with pg.conn() as c:
        row = c.execute('SELECT bundle FROM wh_seeds WHERE id = %s AND NOT deleted', (seed_id,)).fetchone()
    if not row:
        raise ValueError(f'seed {seed_id} not found')
    from hub_services.seed_warehouse.bundle import extract
    tmp = root + '.tmp'
    shutil.rmtree(tmp, ignore_errors=True)
    extract(bytes(row['bundle']), os.path.join(tmp, 'seed'))
    os.makedirs(CACHE_DIR, exist_ok=True)
    os.replace(tmp, root)
    return root


class _Worker:
    def __init__(self, seed_id: str):
        root = seed_root(seed_id)
        log = open(os.path.join(root, 'worker.log'), 'a', encoding='utf-8')
        self.proc = subprocess.Popen(
            [sys.executable, '-u', WORKER, '--seed-root', root],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=log,
            text=True, encoding='utf-8', bufsize=1, cwd=root)
        self._lines: queue.Queue = queue.Queue()
        threading.Thread(target=self._pump, daemon=True).start()

    def _pump(self) -> None:
        for line in self.proc.stdout:
            self._lines.put(line)
        self._lines.put(None)

    def request(self, req: dict, timeout: float = REQUEST_TIMEOUT) -> dict:
        import json
        self.proc.stdin.write(json.dumps(req) + '\n')
        self.proc.stdin.flush()
        try:
            line = self._lines.get(timeout=timeout)
        except queue.Empty:
            self.close()
            raise TimeoutError(f'seed worker did not answer {req.get("op")!r} within {timeout}s')
        if line is None:
            raise RuntimeError('seed worker exited')
        resp = json.loads(line)
        if not resp.get('ok'):
            raise RuntimeError(resp.get('error') or 'seed worker error')
        return resp

    def close(self) -> None:
        try:
            self.proc.kill()
        except Exception:
            pass


def inspect_seed_classes(seed_id: str) -> list[dict]:
    """SourceApiConnector classes a seed offers, with their constructor params."""
    w = _Worker(seed_id)
    try:
        return w.request({'op': 'classes'}, timeout=60)['classes']
    finally:
        w.close()


class SeedSourceConnector(SourceConnector):
    connector_type = 'seed'

    def __init__(self, credentials: dict, seed_id: str | None = None, seed_class: str | None = None):
        super().__init__(credentials)
        if not seed_id or not seed_class or ':' not in seed_class:
            raise ValueError('seed connections need seed_id and seed_class ("module:Class")')
        self.seed_id, self.seed_class = str(seed_id), seed_class
        self._lock = threading.Lock()
        self._worker: _Worker | None = None
        self._ensure_worker()

    @classmethod
    def from_connection(cls, row: dict, credentials: dict) -> 'SeedSourceConnector':
        return cls(credentials, row.get('seed_id'), row.get('seed_class'))

    def _ensure_worker(self) -> _Worker:
        if self._worker is None or self._worker.proc.poll() is not None:
            w = _Worker(self.seed_id)
            try:
                w.request({'op': 'init', 'class': self.seed_class, 'kwargs': self.credentials}, timeout=60)
            except Exception:
                w.close()
                raise
            self._worker = w
        return self._worker

    def keys(self) -> dict[str, KeySpec]:
        return {
            'candles': KeySpec(
                output_kind='frame',
                params={'instrument': str, 'data_rate': str},
                incremental=True,
                default_interval=lambda p: default_interval_seconds(p['data_rate']),
                description="Bars from the seed's source API, UTC-indexed.",
                path='candles/{instrument}/{data_rate}',     # mounted under users/<owner>/<connection>/
            ),
        }

    def fetch(self, key: str, params: dict, since: datetime | None):
        if key != 'candles':
            raise KeyError(f'seed sources have no key {key!r}')
        rate = str(params['data_rate']).upper()
        if rate not in ALL_DATA_RATES:
            raise ValueError(f'unsupported data_rate {rate!r}')
        periods = MAX_COUNT if since is None else periods_needed(rate, datetime.now(timezone.utc) - since, MAX_COUNT)
        with self._lock:
            try:
                resp = self._ensure_worker().request(
                    {'op': 'candles', 'instrument': params['instrument'], 'data_rate': rate, 'periods': periods})
            except (TimeoutError, RuntimeError):
                self._worker = None if self._worker is None or self._worker.proc.poll() is not None else self._worker
                raise
        df = pd.read_json(io.StringIO(resp['frame']), orient='split')
        df.index = pd.DatetimeIndex(pd.to_datetime(df.index, utc=True), name='time')
        return df

    def close(self) -> None:
        if self._worker:
            self._worker.close()
            self._worker = None


def register(registry) -> None:
    registry.register('seed', SeedSourceConnector)
