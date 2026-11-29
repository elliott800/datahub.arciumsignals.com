"""Shared lifecycle for warehouse processes.

Each process is its own OS process. It reports liveness/summary to
process_state every tick and takes commands from process_control — the only
channel machine_heartbeat.py (or the website/CLI) uses to talk to it.
"""
from __future__ import annotations

import atexit
import copy
import json
import os
import signal
import threading
import time
import traceback
from dataclasses import dataclass
from typing import Callable

from hub_services.common import ipc, paths, pg


class CommandError(Exception):
    """A command was understood but could not be carried out; reported in result."""


@dataclass
class TimedTask:
    name: str
    interval: float
    fn: Callable[[], None]
    next_run: float = 0.0


class WarehouseDaemon:
    process_name = ''
    settings_path = ''
    default_settings: dict = {}

    def __init__(self) -> None:
        self.settings = self._load_settings()
        self.paused = False
        self.last_error: str | None = None
        self._tasks: list[TimedTask] = []
        self._stopping = False
        self._marked_stopped = False

    # ── hooks for subclasses ──────────────────────────────────────────────
    def build_tasks(self) -> list[TimedTask]:
        return []

    def handle_command(self, command: str, args: dict) -> dict:
        raise CommandError(f'unknown command {command!r}')

    def summary(self) -> dict:
        return {}

    def on_start(self) -> None:
        pass

    def on_reload(self) -> None:
        pass

    # ── helpers ───────────────────────────────────────────────────────────
    def log(self, msg: str) -> None:
        print(f'[{self.process_name}] {msg}', flush=True)

    def _load_settings(self) -> dict:
        data = paths.load_json(self.settings_path)
        if data is None:
            data = copy.deepcopy(self.default_settings)
            with open(self.settings_path, 'w', encoding='utf-8') as f:
                json.dump(data, f, indent=2)
            print(f'[{self.process_name}] wrote default settings -> {self.settings_path}', flush=True)
        return data

    # ── control channel ───────────────────────────────────────────────────
    def execute_control(self, row: dict) -> None:
        """Run one claimed process_control row and record its outcome."""
        command, args = row['command'], row['args'] or {}
        try:
            if command == 'pause':
                self.paused, result = True, {'paused': True}
            elif command == 'resume':
                self.paused, result = False, {'paused': False}
            elif command == 'reload':
                self.settings = self._load_settings()
                self.on_reload()
                self._tasks = self.build_tasks()
                result = {'reloaded': True}
            else:
                result = self.handle_command(command, args)
            ipc.complete(row['id'], True, result or {})
            self.log(f'command {command} done')
        except CommandError as exc:
            ipc.complete(row['id'], False, {'error': str(exc)})
            self.log(f'command {command} failed: {exc}')
        except Exception as exc:
            ipc.complete(row['id'], False, {'error': f'{type(exc).__name__}: {exc}',
                                            'trace': traceback.format_exc()[-2000:]})
            self.log(f'command {command} crashed: {exc}')

    # ── main loop ─────────────────────────────────────────────────────────
    def _mark_stopped(self) -> None:
        if self._marked_stopped:
            return
        self._marked_stopped = True
        try:
            ipc.write_state(self.process_name, status='stopped', paused=self.paused,
                            summary=self.summary(), last_error=self.last_error)
        except Exception:
            pass

    def _request_stop(self, *_args) -> None:
        self._stopping = True

    def _start_with_heartbeat(self, every: float = 30.0) -> None:
        """on_start() can take minutes (the source manager probes its settings hooks); keep the
        heartbeat going meanwhile so the watchdog doesn't restart a process that is only starting."""
        done = threading.Event()

        def beat() -> None:
            while not done.wait(every):
                try:
                    ipc.touch_state(self.process_name, paused=False, summary={'starting': True}, last_error=None)
                except Exception:
                    pass

        threading.Thread(target=beat, name=f'{self.process_name}-start-beat', daemon=True).start()
        try:
            self.on_start()
        finally:
            done.set()

    def run(self, once: bool = False) -> None:
        pg.ensure_schema()
        ipc.write_state(self.process_name, started=True, summary={'starting': True})
        atexit.register(self._mark_stopped)
        self._start_with_heartbeat()
        self._tasks = self.build_tasks()
        signal.signal(signal.SIGTERM, self._request_stop)
        if hasattr(signal, 'SIGBREAK'):
            signal.signal(signal.SIGBREAK, self._request_stop)
        self.log(f'started pid={os.getpid()} machine={pg.MACHINE_NAME}')
        tick = float(self.settings.get('poll_tick_seconds', 1.0))
        try:
            while not self._stopping:
                for row in ipc.claim_pending(self.process_name):
                    self.execute_control(row)
                if not self.paused:
                    now = time.time()
                    for task in self._tasks:
                        if once or task.next_run <= now:
                            task.next_run = now + task.interval
                            try:
                                task.fn()
                            except Exception as exc:
                                self.last_error = f'{task.name}: {type(exc).__name__}: {exc}'
                                self.log(f'task {task.name} error: {exc}')
                ipc.touch_state(self.process_name, paused=self.paused,
                                summary=self.summary(), last_error=self.last_error)
                if once:
                    break
                time.sleep(tick)
        except KeyboardInterrupt:
            pass
        finally:
            self._mark_stopped()
            self.log('stopped')


def send_command(daemon_cls: type[WarehouseDaemon], command: str, args: dict | None = None,
                 requested_by: str = 'cli', timeout: float = 120.0) -> dict:
    """Queue a command for a warehouse process. If that process isn't running,
    execute the same command in-process so the CLI works either way — the
    command still goes through the control table and the same handler."""
    pg.ensure_schema()
    control_id = ipc.submit(daemon_cls.process_name, command, args, requested_by)
    if ipc.is_alive(daemon_cls.process_name):
        row = ipc.wait_for(control_id, timeout)
        if row and row['status'] in ('done', 'failed'):
            return row
        raise TimeoutError(f'{daemon_cls.process_name} did not complete command #{control_id} in {timeout}s')
    row = ipc.claim_one(control_id)
    if row is not None:
        daemon_cls().execute_control(row)
    return ipc.get_control(control_id)
