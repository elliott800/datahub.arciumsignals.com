"""seed_warehouse — hub process that stores and manages every user's seeds.

Bundles live in wh_seeds as deterministic, canonical-shape zips with
immutable, hash-deduplicated versions per (owner, seed name). Users upload
through the site and machines through /api/machine/seeds; both land in
wh_seed_uploads as pending, and this process validates each one into a seed
version or rejects it with a reason. Planting is done by the machine that
runs the silo (select_seed.py downloads the bundle from the site).

    python hub_services/seed_warehouse/seed_warehouse.py [--once]
    python hub_services/seed_warehouse/seed_warehouse.py --cmd <command> [--args JSON]
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time

_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if _ROOT not in sys.path:
    sys.path.insert(0, _ROOT)

from hub_services.common import paths  # noqa: E402
from hub_services.common.daemon import CommandError, TimedTask, WarehouseDaemon, send_command  # noqa: E402
from hub_services.seed_warehouse import bundle as bundles  # noqa: E402
from hub_services.seed_warehouse import seed_store  # noqa: E402
from hub_services.seed_warehouse.bundle import BundleError  # noqa: E402

SETTINGS_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'seed_warehouse.settings')

DEFAULT_SETTINGS = {
    'poll_tick_seconds': 1.0,
    'platform_owner': 'elliotthamilton800',
    'library_dir': None,
    'intervals': {'process_uploads': 3, 'scan_library': 300},
}


class SeedWarehouse(WarehouseDaemon):
    process_name = 'seed_warehouse'
    settings_path = SETTINGS_PATH
    default_settings = DEFAULT_SETTINGS

    def __init__(self) -> None:
        super().__init__()
        self._last: dict = {}
        self._scan_errors: dict[str, str] = {}

    @property
    def platform_owner(self) -> str:
        return self.settings.get('platform_owner') or DEFAULT_SETTINGS['platform_owner']

    @property
    def library_dir(self) -> str | None:
        d = self.settings.get('library_dir') or paths.SEED_LIBRARY_DIR
        return d if d and os.path.isdir(d) else None

    def build_tasks(self) -> list[TimedTask]:
        from hub_services.common import bots
        iv = {**DEFAULT_SETTINGS['intervals'], **(self.settings.get('intervals') or {})}
        bots.register('seed-upload-bot', 'processor', 'Unpacks and checks seed packages uploaded to the seed warehouse',
                      self.process_name, f"every {int(iv['process_uploads'])} s", int(iv['process_uploads']))
        tasks = [TimedTask('process_uploads', iv['process_uploads'],
                           bots.task_bot_wrap('seed-upload-bot', self.process_uploads, iv['process_uploads'], log_run=False))]
        if self.library_dir:
            bots.register('seed-library-bot', 'processor', 'Scans the seed library folder for new and changed seeds',
                          self.process_name, f"every {int(iv['scan_library'])} s", int(iv['scan_library']))
            tasks.append(TimedTask('scan_library', iv['scan_library'],
                                   bots.task_bot_wrap('seed-library-bot', self.scan_library, iv['scan_library'])))
        return tasks

    def on_start(self) -> None:
        n = seed_store.requeue_stuck_uploads()
        if n:
            self.log(f'requeued {n} upload(s) left processing')

    def summary(self) -> dict:
        try:
            s = seed_store.stats()
        except Exception as exc:
            s = {'error': str(exc)}
        s['last'] = self._last
        if self._scan_errors:
            s['scan_errors'] = self._scan_errors
        return s

    def _stamp(self, task: str, **info) -> None:
        self._last[task] = {'at': time.strftime('%Y-%m-%dT%H:%M:%S'), **info}

    # ── timed tasks ───────────────────────────────────────────────────────
    def process_uploads(self) -> None:
        done = 0
        for up in seed_store.claim_pending_uploads():
            try:
                raw = bytes(up['bundle'])
                b = bundles.build_from_zip(raw)
                seed_id, version, created = seed_store.put_version(
                    up['owner_username'], up['seed_name'], b, 'upload',
                    up.get('description'), source_hash=bundles.sha256(raw))
                seed_store.finish_upload(up['id'], 'ready', seed_id=seed_id)
                self.log(f"upload {up['owner_username']}/{up['seed_name']}: "
                         f"{'stored v' + str(version) if created else 'identical to v' + str(version)}")
            except BundleError as exc:
                seed_store.finish_upload(up['id'], 'rejected', reason=str(exc))
                self.log(f"upload {up['owner_username']}/{up['seed_name']}: rejected — {exc}")
            except Exception as exc:
                seed_store.finish_upload(up['id'], 'rejected', reason=f'{type(exc).__name__}: {exc}')
                self.log(f"upload {up['seed_name']}: error — {exc}")
            done += 1
        if done:
            self._stamp('process_uploads', processed=done)

    def scan_library(self) -> None:
        """Platform seeds: each folder in the seed library becomes a seed owned
        by the platform owner."""
        lib = self.library_dir
        added = 0
        for name in sorted(os.listdir(lib)) if lib else []:
            path = os.path.join(lib, name)
            if not os.path.isdir(path):
                continue
            try:
                b = bundles.build_from_dir(path)
                _, version, created = seed_store.put_version(self.platform_owner, name, b, 'seed_library')
                self._scan_errors.pop(name, None)
                if created:
                    added += 1
                    self.log(f'library {name}: stored v{version}')
            except BundleError as exc:
                if self._scan_errors.get(name) != str(exc):
                    self.log(f'library {name}: skipped — {exc}')
                self._scan_errors[name] = str(exc)
        self._stamp('scan_library', added=added)

    # ── commands ──────────────────────────────────────────────────────────
    def handle_command(self, command: str, args: dict) -> dict:
        handler = getattr(self, f'cmd_{command}', None)
        if handler is None:
            raise CommandError(f'unknown command {command!r}')
        try:
            return handler(args)
        except BundleError as exc:
            raise CommandError(f'invalid bundle: {exc}') from None
        except KeyError as exc:
            raise CommandError(f'missing argument {exc}') from None

    def _owner(self, args: dict) -> str:
        return args.get('owner') or self.platform_owner

    def cmd_list(self, args: dict) -> dict:
        if args.get('name'):
            return {'versions': seed_store.versions(self._owner(args), args['name'])}
        return {'seeds': seed_store.list_seeds(args.get('owner'), bool(args.get('include_deleted')))}

    def cmd_import(self, args: dict) -> dict:
        path = args.get('path')
        if not path or not os.path.exists(path):
            raise CommandError(f'path not found: {path}')
        if os.path.isdir(path):
            b, source_hash = bundles.build_from_dir(path), None
        else:
            with open(path, 'rb') as f:
                raw = f.read()
            b, source_hash = bundles.build_from_zip(raw), bundles.sha256(raw)
        name = args.get('name') or b.header.get('seed_name') or b.header.get('name') \
            or os.path.splitext(os.path.basename(os.path.normpath(path)))[0]
        seed_id, version, created = seed_store.put_version(self._owner(args), name, b, 'import',
                                                           source_hash=source_hash)
        return {'id': seed_id, 'owner': self._owner(args), 'name': name, 'version': version, 'created': created}

    def cmd_export(self, args: dict) -> dict:
        row = seed_store.get(self._owner(args), args['name'], args.get('version'))
        if not row:
            raise CommandError(f"seed {args['name']!r} not found")
        dest = args.get('dest')
        if not dest:
            raise CommandError('export needs dest (a .zip path or an empty/new folder)')
        data = bytes(row['bundle'])
        if dest.lower().endswith('.zip'):
            os.makedirs(os.path.dirname(os.path.abspath(dest)), exist_ok=True)
            with open(dest, 'wb') as f:
                f.write(data)
        else:
            if os.path.isdir(dest) and os.listdir(dest):
                raise CommandError(f'export folder is not empty: {dest}')
            os.makedirs(dest, exist_ok=True)
            bundles.extract(data, dest)
        return {'name': row['seed_name'], 'version': row['version'], 'dest': dest}

    def cmd_delete(self, args: dict) -> dict:
        return {'name': args['name'], 'versions_marked_deleted': seed_store.soft_delete(self._owner(args), args['name'])}

    def cmd_purge(self, args: dict) -> dict:
        return {'name': args['name'],
                'versions_purged': seed_store.purge(self._owner(args), args['name'], args.get('version'))}

    def cmd_scan(self, args: dict) -> dict:
        if not self.library_dir:
            raise CommandError('no seed library directory configured')
        self.scan_library()
        return self._last.get('scan_library', {})

    def cmd_process_uploads(self, args: dict) -> dict:
        self.process_uploads()
        return self._last.get('process_uploads', {'processed': 0})


def main() -> int:
    ap = argparse.ArgumentParser(description='Hub seed warehouse.')
    ap.add_argument('--once', action='store_true', help='run every timed task once and exit')
    ap.add_argument('--cmd', help='send one command (list, import, export, delete, purge, scan, process_uploads)')
    ap.add_argument('--args', default='{}', help='JSON arguments for --cmd')
    ap.add_argument('--timeout', type=float, default=600.0)
    a = ap.parse_args()
    if a.cmd:
        row = send_command(SeedWarehouse, a.cmd, json.loads(a.args), requested_by='cli', timeout=a.timeout)
        print(f"{a.cmd}: {row['status'] if row else 'no result'}")
        print(json.dumps((row or {}).get('result'), indent=2, default=str))
        return 0 if row and row['status'] == 'done' else 1
    SeedWarehouse().run(once=a.once)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
