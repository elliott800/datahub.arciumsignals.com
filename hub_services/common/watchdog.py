"""
Watchdog for the hub's background services, run inside hub_server.py.

Every service (site.config.json "processes") writes a heartbeat to process_state each tick. If one
stops ticking for `stale_seconds` while not paused (crashed, hung, or pm2 gave up after repeated
crashes), the watchdog restarts it with `pm2 restart <site>-<process>`, at most once per
`cooldown_seconds` per service. It also builds the public /status summary.

The pm2 name of a process is "<site domain>-<process>" (add-site); its heartbeat name is the same
process with "-" written as "_" (source-manager -> source_manager).
"""
from __future__ import annotations

import json
import os
import shutil
import subprocess
import threading
import time
from datetime import datetime, timezone

SAFE_SUMMARY_KEYS = ('hooks_enabled', 'hooks_error', 'rows_last_tick', 'ticks_total', 'ticks_last_flush',
                     'connected', 'last_tick', 'instruments', 'seeds', 'versions')


def site_processes(app_dir: str) -> list[str]:
    try:
        with open(os.path.join(app_dir, 'site.config.json'), encoding='utf-8') as f:
            return list((json.load(f).get('processes') or {}).keys())
    except (OSError, ValueError):
        return []


def site_domain(app_dir: str) -> str | None:
    """The pm2 app name of the web process: pm2 sets $name; on the server the app lives in
    /var/www/<domain>/app."""
    if os.environ.get('name'):
        return os.environ['name']
    parts = os.path.abspath(app_dir).replace('\\', '/').split('/')
    if len(parts) >= 3 and parts[-3] == 'www' and parts[-1] == 'app':
        return parts[-2]
    return None


class Watchdog:
    def __init__(self, app_dir: str, stale_seconds: float = 300, cooldown_seconds: float = 900,
                 every_seconds: float = 60) -> None:
        self.app_dir = app_dir
        self.domain = site_domain(app_dir)
        self.processes = site_processes(app_dir)
        self.stale, self.cooldown, self.every = stale_seconds, cooldown_seconds, every_seconds
        self.pm2 = shutil.which('pm2') or next((p for p in ('/usr/bin/pm2', '/usr/local/bin/pm2') if os.path.exists(p)), None)
        self.last_restart: dict[str, float] = {}
        self.restarts: list[dict] = []
        self.last_check: dict = {'at': None, 'services': [], 'error': None}
        self._lock = threading.Lock()

    @property
    def can_restart(self) -> bool:
        return bool(self.pm2 and self.domain)

    def _states(self) -> dict[str, dict]:
        from hub_services.common import pg
        with pg.conn() as c:
            rows = c.execute(f"SELECT * FROM {pg.tbl('process_state')} WHERE machine_name = %s",
                             (pg.MACHINE_NAME,)).fetchall()
        return {r['process_name']: r for r in rows}

    def check(self) -> dict:
        now = datetime.now(timezone.utc)
        try:
            states = self._states()
        except Exception as exc:
            with self._lock:
                self.last_check = {'at': now.isoformat(), 'services': [], 'error': f'database: {type(exc).__name__}'}
            return self.last_check
        services = []
        for proc in self.processes:
            row = states.get(proc.replace('-', '_'))
            age = (now - row['last_tick_at']).total_seconds() if row and row.get('last_tick_at') else None
            paused = bool(row and row.get('paused'))
            stale = not paused and (age is None or age > self.stale)
            summary = (row or {}).get('summary') or {}
            services.append({'process': proc, 'status': 'stale' if stale else (row['status'] if row else 'never started'),
                             'paused': paused, 'seconds_since_tick': None if age is None else int(age),
                             'summary': {k: summary[k] for k in SAFE_SUMMARY_KEYS if k in summary}})
            if stale:
                self._restart(proc, age)
        with self._lock:
            self.last_check = {'at': now.isoformat(), 'services': services, 'error': None}
        return self.last_check

    def _restart(self, proc: str, age: float | None) -> None:
        if not self.can_restart:
            return
        t = time.time()
        if t - self.last_restart.get(proc, 0) < self.cooldown:
            return
        self.last_restart[proc] = t
        name = f'{self.domain}-{proc}'
        r = subprocess.run([self.pm2, 'restart', name], capture_output=True, text=True, timeout=60)
        entry = {'at': datetime.now(timezone.utc).isoformat(), 'process': proc,
                 'silent_seconds': None if age is None else int(age), 'ok': r.returncode == 0}
        print(f"[watchdog] restarted {name} after {entry['silent_seconds']}s without a tick: "
              f"{'ok' if entry['ok'] else (r.stderr or r.stdout).strip()[-200:]}", flush=True)
        with self._lock:
            self.restarts = (self.restarts + [entry])[-20:]

    def status(self) -> dict:
        with self._lock:
            return {**self.last_check, 'watchdog': {'restarting': self.can_restart, 'stale_after_seconds': int(self.stale),
                                                    'recent_restarts': list(self.restarts)}}

    def run_forever(self) -> None:
        time.sleep(30)   # let the services start and tick after a deploy
        while True:
            try:
                self.check()
            except Exception as exc:   # never let the watchdog take the web server down
                print(f'[watchdog] check failed: {type(exc).__name__}: {exc}', flush=True)
            time.sleep(self.every)

    def start(self) -> None:
        threading.Thread(target=self.run_forever, name='watchdog', daemon=True).start()
