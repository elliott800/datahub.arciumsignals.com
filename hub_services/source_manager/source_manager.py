"""source_manager — warehouse process that runs the source catalog.

A hook is (connection, key, params) on a schedule. Each due hook is fetched
from its connector, validated against the single output contract (Series,
DataFrame, or a collection of DataFrames), and written to the records table:
  update mode — incremental, only rows past the stored checkpoint, never overwritten
  record mode — every run stored as its own snapshot (run_key = run time)

Runs as its own process; talks to machine_heartbeat.py only through the
warehouse process_state / process_control tables.

    python hub_services/source_manager/source_manager.py [--once]
"""
from __future__ import annotations

import argparse
import os
import random
import sys
import threading
import time
import urllib.error
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone

_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if _ROOT not in sys.path:
    sys.path.insert(0, _ROOT)

from hub_services.common import paths  # noqa: E402
from hub_services.common.daemon import CommandError, TimedTask, WarehouseDaemon  # noqa: E402
from hub_services.common import bots  # noqa: E402
from hub_services.source_manager import articles, lists, trackers, watchlist, capsule_check, catalog, market_hours, options_store, records_store, registry, source_errors, storage  # noqa: E402
from hub_services.source_manager.broker.base import DataContractError, data_tree  # noqa: E402
from hub_services.source_manager.records_store import InvalidOutput  # noqa: E402

SETTINGS_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'source_manager.settings')

DEFAULT_SETTINGS = {
    'poll_tick_seconds': 1.0,
    'max_workers': 12,
    'connection_workers': 3,         # max hooks of one connection in flight (slow vendors can't starve others)
    'connections': {
        'oanda_practice': {'type': 'oanda', 'credentials': 'hub.settings:oanda'},
    },
    'hooks': [
        {'connection': 'oanda_practice', 'key': 'candles', 'mode': 'update',
         'grid': {'instrument': ['EUR_USD', 'GBP_USD', 'USD_JPY', 'AUD_USD', 'USD_CAD',
                                 'USD_CHF', 'NZD_USD', 'EUR_JPY', 'GBP_JPY', 'EUR_GBP'],
                  'data_rate': '*'}},
    ],
}


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _intraday(rate) -> bool:
    """Seconds, minutes or hours: S5..S30, M1..M30, H1..H12 (not D, W or the month 'M')."""
    return isinstance(rate, str) and len(rate) > 1 and rate[0] in 'SMH' and rate[1:].isdigit()


class _SkipDryRun(Exception):
    pass


def _next_in(h: dict, interval: float) -> float:
    """Seconds until a hook's next run after a good one: a session with a fixed time (us_close: the next trading
    day's end of day) sets it, else the interval; a little jitter keeps hooks that started together from bunching."""
    fixed = market_hours.seconds_until_next(h['params'].get('session'))
    return fixed + random.uniform(0, 120) if fixed is not None else interval * random.uniform(1.0, 1.05)


_MEMLOG: dict = {'_': (0, 0.0)} if os.environ.get('HUB_MEMLOG') else {}   # job kind -> (runs, RSS MB grown)


def _rss_mb() -> float:
    try:
        with open('/proc/self/statm') as f:
            return int(f.read().split()[1]) * 4096 / 2 ** 20
    except OSError:
        return 0.0


def _malloc_trim() -> None:
    """Hand freed memory back to the system (glibc keeps it otherwise: large temporary buffers, such as the EDGAR
    report texts, left the process growing until pm2's memory limit restarted it). No-op off glibc."""
    try:
        import ctypes
        ctypes.CDLL('libc.so.6').malloc_trim(0)
    except Exception:
        pass


class SourceManager(WarehouseDaemon):
    process_name = 'source_manager'
    settings_path = SETTINGS_PATH
    default_settings = DEFAULT_SETTINGS

    def __init__(self) -> None:
        super().__init__()
        self.force_all = False
        self._connectors: dict = {}
        self._rows_last_tick = 0
        self._ran_last_tick = 0
        self._storage_plan: dict | None = None
        self._storage_raw: dict | None = None         # the plan with its stream table, for runway checks
        self._storage_thread: threading.Thread | None = None
        self._pool: ThreadPoolExecutor | None = None
        self._inflight: dict[str, str] = {}          # hook_id -> connection
        self._inflight_lock = threading.Lock()

    # ── lifecycle ─────────────────────────────────────────────────────────
    def on_start(self) -> None:
        if registry.DISCOVERY_ERRORS:
            self.log(f'connector discovery errors: {registry.DISCOVERY_ERRORS}')
        self._sync_settings()
        self._backfill_paths()
        self._register_bots()

    # ── the bot manager (common/bots.py) ──────────────────────────────────
    def _register_bots(self) -> None:
        st = storage.settings_of(self.settings)
        wl_every = int((self.settings.get('watchlist') or {}).get('interval_seconds', 600))
        bots.register('storage-bot', 'maintenance', 'Projects how much the warehouse will hold over its horizon and '
                      'trims the oldest rows of the largest streams to stay within the storage budget',
                      self.process_name, f"every {int(st['interval_seconds'])} s", int(st['interval_seconds']))
        bots.register('watchlist-bot', 'maintenance', "Syncs each fund's holdings into its watchlist, turns trackers "
                      'into jobs (end-of-day options), gives new stocks their bar jobs, refreshes the Webull bars at '
                      'their rates, and keeps one recorder per asset', self.process_name, f'every {wl_every} s', wl_every)
        n = bots.assign_hooks(self.process_name)
        bots.refresh_job_bots()
        self.log(f'bots: registered; {n} jobs given their bot')

    def _bots_tick(self) -> None:
        _malloc_trim()
        try:
            bots.assign_hooks(self.process_name)
            bots.refresh_job_bots()
        except Exception as exc:
            self.log(f'bots: {type(exc).__name__}: {exc}')

    def on_reload(self) -> None:
        registry.discover()                     # pick up newly added broker/*_source_api.py files
        self._close_connectors()
        self._sync_settings()

    def build_tasks(self) -> list[TimedTask]:
        st = storage.settings_of(self.settings)
        return [TimedTask('run_hooks', float(self.settings.get('poll_tick_seconds', 1.0)), self._run_due),
                TimedTask('storage', float(st['interval_seconds']), self._storage_tick),
                TimedTask('watchlist', float((self.settings.get('watchlist') or {}).get('interval_seconds', 600)),
                          self._watchlist_tick),
                TimedTask('bots', 60.0, self._bots_tick)] + self._memory_tasks()

    # -- memory diagnosis (HUB_TRACEMALLOC=1): every 5 minutes, log what grew most since the start --
    def _memory_tasks(self) -> list[TimedTask]:
        if os.environ.get('HUB_MEMLOG'):
            def by_job() -> None:
                top = sorted(_MEMLOG.items(), key=lambda kv: -kv[1][1])[:8]
                self.log(f'memory: rss {_rss_mb():.0f} MB; growth during runs, by job kind: '
                         + '; '.join(f'{k} {mb:+.0f} MB over {n} runs' for k, (n, mb) in top))
            return [TimedTask('memory', 300.0, by_job)]
        if not os.environ.get('HUB_TRACEMALLOC'):
            return []
        import tracemalloc
        tracemalloc.start(8)
        self._mem_base = tracemalloc.take_snapshot()

        def report() -> None:
            snap = tracemalloc.take_snapshot().filter_traces([tracemalloc.Filter(False, tracemalloc.__file__)])
            top = snap.compare_to(self._mem_base, 'traceback')[:8]
            self.log(f'memory: traced {tracemalloc.get_traced_memory()[0] / 2**20:.0f} MB')
            for st in top:
                frames = ' <- '.join(f'{f.filename.rsplit("/", 2)[-1]}:{f.lineno}' for f in list(st.traceback)[::-1][:5])
                self.log(f'memory: +{st.size_diff / 2**20:.1f} MB ({st.count_diff:+d} blocks) {frames}')
        return [TimedTask('memory', 300.0, report)]

    # ── storage: project the horizon, trim to fit the budget ──────────────
    def _storage_tick(self) -> None:
        if self._storage_thread and self._storage_thread.is_alive():
            return
        self._storage_thread = threading.Thread(target=bots.task_bot_wrap('storage-bot', self._storage_pass),
                                                name='storage', daemon=True)
        self._storage_thread.start()

    def _storage_pass(self, apply: bool = True) -> dict:
        p = storage.plan(self.settings)
        if p['over_budget']:
            self.log(f"storage: OVER BUDGET — even keep_rows={p['min_keep_rows']} projects "
                     f"{p['projected_gb']} GB > {p['usable_gb']} GB usable; new hooks are refused")
        if p['warning']:
            self.log(f"storage: {p['warning']} ({p['gb_per_year']} GB/year; {p['db_gb_now']} of "
                     f"{p['usable_gb']} GB usable)")
        if apply:
            p['pruned_rows'] = storage.prune(p, self.log)
        self._storage_raw = p
        self._storage_plan = storage.public(p)
        return self._storage_plan

    def summary(self) -> dict:
        try:
            s = catalog.status_counts()
        except Exception as exc:
            s = {'error': str(exc)}
        s.update(rows_last_tick=self._rows_last_tick, hooks_ran_last_tick=self._ran_last_tick,
                 hooks_in_flight=len(self._inflight),
                 connector_types=sorted(registry.CONNECTOR_REGISTRY))
        if self._storage_plan:
            sp = self._storage_plan
            s['storage'] = {k: sp.get(k) for k in ('keep_rows', 'over_budget', 'db_gb_now', 'projected_gb',
                                                   'budget_gb', 'usable_gb', 'horizon_years', 'computed_at',
                                                   'runway_years', 'min_runway_years', 'low_runway', 'warning',
                                                   'gb_per_year')}
            s['storage']['growth_by_connection'] = dict(sorted(
                ((n, b['gb_per_year']) for n, b in (sp.get('by_connection') or {}).items() if b['gb_per_year'] > 0),
                key=lambda kv: -kv[1])[:8])
        if registry.DISCOVERY_ERRORS:
            s['discovery_errors'] = registry.DISCOVERY_ERRORS
        return s

    # ── connections ───────────────────────────────────────────────────────
    def _close_connectors(self) -> None:
        for c in self._connectors.values():
            try:
                c.close()
            except Exception:
                pass
        self._connectors.clear()

    def _connector(self, name: str):
        if name in self._connectors:
            return self._connectors[name]
        row = catalog.get_connection(name)
        if not row:
            raise CommandError(f'connection {name!r} does not exist')
        if not row['enabled']:
            raise CommandError(f'connection {name!r} is disabled')
        inst = self._build(row)
        self._connectors[name] = inst
        return inst

    def _build(self, row: dict):
        cls = registry.get(row['connector_type'])
        creds = paths.resolve_ref(row['credentials_ref'], self.settings)
        builder = getattr(cls, 'from_connection', None)
        return builder(row, creds) if builder else cls(creds)

    @staticmethod
    def _keys_summary(connector) -> dict:
        out = {}
        for key, spec in connector.keys().items():
            out[key] = {
                'path': spec.path,
                'output_kind': spec.output_kind,
                'params': {n: (t.__name__ if isinstance(t, type) else '/'.join(x.__name__ for x in t))
                           for n, t in spec.params.items()},
                'incremental': spec.incremental,
                'description': spec.description,
            }
        return out

    def _drop_connector(self, name: str) -> None:
        inst = self._connectors.pop(name, None)
        if inst is not None:
            try:
                inst.close()
            except Exception:
                pass

    def _add_connection(self, name: str, connector_type: str, credentials_ref: str,
                        enabled: bool = True, owner: str | None = None,
                        seed_id: str | None = None, seed_class: str | None = None,
                        path_prefix: str | None = None) -> dict:
        try:
            registry.get(connector_type)
        except KeyError as exc:
            raise CommandError(str(exc)) from None
        row = {'connection_name': name, 'connector_type': connector_type, 'credentials_ref': credentials_ref,
               'seed_id': seed_id, 'seed_class': seed_class}
        try:
            probe = self._build(row)
        except Exception as exc:
            raise CommandError(f'could not build {connector_type} connection: {exc}') from None
        try:
            keys = self._keys_summary(probe)
            key_errors = probe.key_errors()
        finally:
            try:
                probe.close()
            except Exception:
                pass
        problems = [(f'{name}.{k}', '; '.join(errs)) for k, errs in key_errors.items()]
        if path_prefix:
            try:
                path_prefix = '/'.join(data_tree.split_path(path_prefix))
            except DataContractError as exc:
                problems += exc.violations
        if problems:
            source_errors.flag('connection', problems, connection=name)
            raise CommandError(f'{name}: keys must declare valid data paths — '
                               + '; '.join(f'{p}: {m}' for p, m in problems))
        origin = 'seed' if connector_type == 'seed' else ('platform' if owner is None else 'user')
        catalog.upsert_connection(name, connector_type, credentials_ref, enabled, owner=owner,
                                  origin=origin, seed_id=seed_id, seed_class=seed_class, keys=keys,
                                  path_prefix=path_prefix or None)
        self._drop_connector(name)
        return {'connection': name, 'connector_type': connector_type, 'enabled': enabled,
                'owner': owner, 'keys': sorted(keys)}

    def _runway_problem(self, connection: str, key: str, params: dict) -> str | None:
        """Why a new intraday hook may not be added: it would leave under min_runway_years of disk."""
        p = self._storage_raw
        if not p or not _intraday(params.get('data_rate')):
            return None
        conn = catalog.get_connection(connection) or {}
        growth = storage._nominal_growth({'connector_type': conn.get('connector_type'), 'key': key,
                                          'params': params}) or 0.0
        runway = storage.runway_with(p, 'ohlcv' if key.startswith('candles') else 'values', growth)
        if runway is None or runway >= p['min_runway_years']:
            return None
        return (f"storage: with this job the Data Hub runs out of storage in {runway:.1f} years, under the "
                f"{p['min_runway_years']:g}-year minimum; raise the budget (now {p['budget_gb']} GB) or "
                f"use a slower data rate")

    # ── hook submission (the only path that writes hooks) ─────────────────
    def _submit(self, spec: dict, submitted_by: str, skip_unchanged: bool = False, dry_run: bool = True) -> dict:
        connection, key = spec.get('connection'), spec.get('key')
        if not connection or not key:
            raise CommandError('submit_hook needs connection and key')
        mode = spec.get('mode', 'update')
        if mode not in catalog.MODES:
            raise CommandError(f'mode must be one of {catalog.MODES}')
        if 'grid' in spec and 'params' in spec:
            raise CommandError('give params or grid, not both')
        params_list = catalog.expand_grid(spec['grid']) if 'grid' in spec else [spec.get('params') or {}]
        enabled = bool(spec.get('enabled', True))
        every = spec.get('every')

        connector = self._connector(connection)
        keys = connector.keys()
        kspec = keys.get(key)
        if kspec is None:
            raise CommandError(f'{connection} has no key {key!r}; available: {sorted(keys)}')
        declared = spec.get('output_kind')
        if declared and declared != kspec.output_kind:
            raise CommandError(f'key {key!r} returns {kspec.output_kind!r}, not {declared!r}')

        prefix = catalog.path_prefix_for(catalog.get_connection(connection))
        submitted, unchanged, failed = [], [], []
        for params in params_list:
            hook_id = catalog.hook_id_for(connection, key, params)
            errors = kspec.validate_params(params)
            if errors:
                failed.append({'hook_id': hook_id, 'reason': '; '.join(errors)})
                continue
            try:
                data_path = kspec.resolve_path(params, prefix)
            except (DataContractError, KeyError) as exc:
                failed.append({'hook_id': hook_id, 'reason': f'bad data path: {exc}'})
                continue
            clash = catalog.path_conflict(data_path, hook_id)
            if clash:
                problem = f'overlaps {clash} — every hook needs its own place in the data tree'
                source_errors.flag('dry_run', [(data_path, problem)], connection, hook_id)
                failed.append({'hook_id': hook_id, 'reason': f'{data_path} {problem}'})
                continue
            try:
                interval = int(every) if every else kspec.interval_for(params)
            except Exception as exc:
                failed.append({'hook_id': hook_id, 'reason': f'bad interval: {exc}'})
                continue
            if interval < 1:
                failed.append({'hook_id': hook_id, 'reason': 'interval must be >= 1 second'})
                continue
            existing = catalog.get_hook(hook_id)
            short = None if existing else self._runway_problem(connection, key, params)
            if short:
                # only new fast streams (intraday bars) are refused; economic series, filings and
                # daily-or-slower bars are small and still get added
                failed.append({'hook_id': hook_id, 'reason': short})
                continue
            if (skip_unchanged and existing and existing['mode'] == mode
                    and existing['interval_seconds'] == interval and existing['enabled'] == enabled):
                if existing.get('data_path') != data_path:
                    catalog.set_data_path(hook_id, data_path)
                unchanged.append(hook_id)
                continue
            try:
                if not dry_run:       # bulk submissions (watchlist): the first real run checks the contract
                    raise _SkipDryRun
                since = _now() - timedelta(seconds=interval * 3) if kspec.incremental else None
                out = connector.fetch_data(key, params, since, data_path)   # data contract enforced
                records_store.normalize(out, kspec.output_kind)
                capsule_check.check(out, data_path)   # mounts + trims in the engine's DataCapsule
            except DataContractError as exc:
                source_errors.flag('dry_run', exc.violations, connection, hook_id)
                failed.append({'hook_id': hook_id, 'reason': f'invalid output: {exc}'})
                continue
            except InvalidOutput as exc:
                source_errors.flag('dry_run', [(data_path, str(exc))], connection, hook_id)
                failed.append({'hook_id': hook_id, 'reason': f'invalid output: {exc}'})
                continue
            except _SkipDryRun:
                pass
            except urllib.error.HTTPError as exc:          # the provider answered "no": a real refusal
                failed.append({'hook_id': hook_id, 'reason': f'dry-run fetch failed: HTTP {exc.code}: {exc.reason}'})
                continue
            except (TimeoutError, ConnectionError, OSError) as exc:
                # The provider didn't answer (e.g. FRED timing out): that says nothing about the hook,
                # so it is created and its first real run checks the contract.
                self.log(f'{hook_id}: dry-run skipped, provider unreachable ({type(exc).__name__}); first run will check')
            except Exception as exc:
                failed.append({'hook_id': hook_id, 'reason': f'dry-run fetch failed: {type(exc).__name__}: {exc}'})
                continue
            catalog.upsert_hook(hook_id, connection, key, params, kspec.output_kind, mode, interval,
                                enabled, submitted_by, first_run_delay=random.uniform(0, min(interval, 10)),
                                data_path=data_path)
            submitted.append(hook_id)
        return {'submitted': submitted, 'unchanged': unchanged, 'failed': failed}

    def _sync_settings(self) -> None:
        for name, cfg in (self.settings.get('connections') or {}).items():
            try:
                self._add_connection(name, cfg['type'], cfg['credentials'], cfg.get('enabled', True),
                                     path_prefix=cfg.get('path_prefix'))
            except Exception as exc:
                self.log(f'settings connection {name!r} skipped: {exc}')
        self._move_renamed_keys()
        wl = self.settings.get('watchlist') or {}
        hooks = list(self.settings.get('hooks') or [])
        for fund, area in (wl.get('funds') or {}).items():      # the watchlist's fund holdings
            hooks.append({'connection': wl.get('holdings_connection', 'holdings'), 'key': f'{area}.holdings',
                          'mode': 'update', 'params': {'fund': fund}})
        wanted, complete = set(), True
        for spec in hooks:
            try:
                res = self._submit(spec, 'settings', skip_unchanged=True)
                wanted.update(res['submitted'] + res['unchanged'] + [f['hook_id'] for f in res['failed']])
                for hook_id in res['submitted'] + res['unchanged']:
                    catalog.subscribe(catalog.PLATFORM, hook_id)
                self.log(f"settings hooks {spec.get('connection')}/{spec.get('key')}: "
                         f"{len(res['submitted'])} submitted, {len(res['unchanged'])} unchanged, "
                         f"{len(res['failed'])} failed")
                for f in res['failed']:
                    self.log(f"  rejected {f['hook_id']}: {f['reason']}")
            except Exception as exc:
                complete = False
                self.log(f'settings hook {spec!r} skipped: {exc}')
        if complete:   # the settings file is the record of its hooks: ones it no longer lists stop (data kept)
            dropped = [h['hook_id'] for h in catalog.list_hooks()
                       if h.get('submitted_by') == 'settings' and h.get('enabled') and h['hook_id'] not in wanted]
            for hook_id in dropped:
                catalog.set_enabled(hook_id, False)
            if dropped:
                self.log(f'settings: {len(dropped)} hooks no longer in the settings were disabled (data kept)')
        # Re-applying the settings switches their hooks back on, including fallback-source hooks the
        # one-recorder rule had turned off: apply the rule again at once, not at the next watchlist pass.
        try:
            lists.ensure_schema()
            lists.apply_recorders(self.settings.get('recorders') or {}, set(), self.log)
        except Exception as exc:
            self.log(f'recorders after settings sync: {type(exc).__name__}: {exc}')

    # ── trackers: each tracker's symbols get its record hook (see trackers.py) ──
    def _tracker_pass(self) -> dict:
        cfg = {k: v for k, v in (self.settings.get('trackers') or {}).items() if not k.startswith('_')}
        made = trackers.seed(cfg)
        if made:
            self.log(f'trackers: made {", ".join(made)}')
        gone = trackers.prune(cfg)
        if gone:
            self.log(f'trackers: removed lists of trackers no longer in settings: {", ".join(gone)}')
        retired = [h['hook_id'] for h in catalog.list_hooks()     # a tracker taken out of settings records nothing
                   if str(h.get('submitted_by') or '').startswith('tracker:') and h.get('enabled')
                   and h['submitted_by'].split(':', 1)[1] not in cfg]
        for hook_id in retired:
            catalog.set_enabled(hook_id, False)
        if retired:
            self.log(f'trackers: {len(retired)} hooks of trackers no longer in settings switched off (their data is kept)')
        resolved = trackers.resolve(watchlist.fund_top)
        out = {}
        for name, spec in cfg.items():
            rec = spec.get('record')
            if not rec:
                continue
            syms = sorted({s for cat in resolved.get(name, {}).values() for s in cat})
            by = f'tracker:{name}'
            res = {'submitted': [], 'unchanged': [], 'failed': []}
            if syms:
                hook = {'connection': rec['connection'], 'key': rec['key'], 'mode': rec.get('mode', 'record'),
                        'grid': {rec.get('symbol_param', 'ticker'): syms, **{k: [v] for k, v in (rec.get('params') or {}).items()}}}
                if rec.get('every'):
                    hook['every'] = rec['every']
                res = self._submit(hook, by, skip_unchanged=True, dry_run=False)
            wanted = set(res['submitted']) | set(res['unchanged'])
            stale = [h['hook_id'] for h in catalog.list_hooks()
                     if h.get('submitted_by') == by and h.get('enabled') and h['hook_id'] not in wanted]
            for hook_id in stale:
                catalog.set_enabled(hook_id, False)
            out[name] = {'symbols': len(syms), 'new': len(res['submitted']), 'off': len(stale), 'failed': len(res['failed'])}
            if res['submitted'] or stale or res['failed']:
                self.log(f"tracker {name}: {len(syms)} symbols, {len(res['submitted'])} new hooks, {len(stale)} off, "
                         f"{len(res['failed'])} failed" + (f" ({res['failed'][0]['reason']})" if res['failed'] else ''))
        return out

    # ── watchlist: fund members + added stocks get candle hooks at every rate ──
    def _watchlist_tick(self) -> None:
        if getattr(self, '_wl_thread', None) and self._wl_thread.is_alive():
            return
        self._wl_thread = threading.Thread(target=bots.task_bot_wrap('watchlist-bot', self._watchlist_pass),
                                           name='watchlist', daemon=True)
        self._wl_thread.start()

    @property
    def _wl_gate(self) -> 'watchlist.SourceGate':
        if not hasattr(self, '_wl_gate_obj'):
            self._wl_gate_obj = watchlist.SourceGate(int((self.settings.get('watchlist') or {}).get('gate_seconds', 3600)))
        return self._wl_gate_obj

    def _watchlist_pass(self) -> dict:
        """Sync fund members, then give queued stocks their coarse hooks (M/W/D, full history)
        and stocks whose daily bars are in their fine hooks (H1..M1). Waits while the stock
        source can't serve bars. Applies per-rate retention."""
        wl = self.settings.get('watchlist') or {}
        if not wl:
            return {}
        try:
            watchlist.ensure_schema()
            lists.ensure_schema()
            # each fund's holdings are a watchlist named after the fund; collections and the Discord
            # forum assets are declared lists; every list with record = true is recorded
            synced = lists.sync(wl.get('funds') or {}, self.settings.get('lists') or {}, watchlist.fund_members())
            try:
                synced['trackers'] = self._tracker_pass()
            except Exception as exc:
                self.log(f'trackers: {type(exc).__name__}: {exc}')
            if not getattr(self, '_options_view_ok', False):
                try:
                    options_store.ensure_daily_view()
                    self._options_view_ok = True
                except Exception as exc:
                    self.log(f'wh_options_daily view: {type(exc).__name__}: {exc}')
            prefs = self.settings.get('recorders') or {}
            src = wl.get('source') or {}
            conn = src.get('connection', 'webull')
            keys = {'stocks': src.get('stocks', 'stocks.candles'), 'etfs': src.get('etfs', 'etfs.candles')}
            probe = {'instrument': src.get('probe', 'AAPL'), 'data_rate': 'D'}
            ok, reason = self._wl_gate.check(
                lambda: self._connector(conn).fetch(keys['stocks'], probe, _now() - timedelta(days=5)))
            rows = watchlist.listing()
            if not ok:
                watchlist.set_stage([r['symbol'] for r in rows if r['stage'] in ('queued', 'waiting')], 'waiting',
                                    f'{conn} cannot serve stock bars yet: {reason}')
                fallback = self._watchlist_fallback(rows, wl.get('fallback') or {})
                rec = lists.apply_recorders(prefs, {conn}, self.log)
                return {'synced': synced, 'waiting': reason, 'fallback_hooks': fallback, 'recorders': rec,
                        'stages': watchlist.counts()}
            every = wl.get('every') or {}
            done_daily = watchlist.daily_done(conn, list(keys.values()))
            submitted = 0
            for stage, rates in (('coarse', wl.get('coarse_rates', ['M', 'W', 'D'])),
                                 ('fine', wl.get('fine_rates', ['H1', 'M30', 'M15', 'M5', 'M1']))):
                for kind, key in keys.items():
                    if stage == 'coarse':
                        todo = [r['symbol'] for r in rows if r['kind'] == kind and r['stage'] in ('queued', 'waiting')]
                    else:
                        # Names already past this stage are checked once per process start too, so a
                        # change to fine_rates (e.g. H4 added) reaches them; unchanged hooks are skipped.
                        seen = self.__dict__.setdefault('_fine_checked', set())
                        sig = (kind, tuple(rates))
                        todo = [r['symbol'] for r in rows if r['kind'] == kind and r['symbol'] in done_daily
                                and (r['stage'] == 'coarse' or (r['stage'] == 'fine' and (sig, r['symbol']) not in seen))]
                        seen.update((sig, s) for s in todo)
                    if not todo:
                        continue
                    for rate in rates:
                        for i in range(0, len(todo), 200):
                            spec = {'connection': conn, 'key': key, 'mode': 'update',
                                    'grid': {'instrument': todo[i:i + 200], 'data_rate': [rate]}}
                            spec['every'] = int(wl.get('hook_every', 7 * 86400))   # refresher keeps them current
                            res = self._submit(spec, 'watchlist', skip_unchanged=True, dry_run=False)
                            submitted += len(res['submitted'])
                            for hid in res['submitted'] + res['unchanged']:
                                catalog.subscribe(catalog.PLATFORM, hid)
                    watchlist.set_stage(todo, stage, None)
            refreshed = 0
            last = self.__dict__.setdefault('_wl_refreshed', {})
            connector = self._connector(conn)
            for key in keys.values():
                for rate in list(wl.get('coarse_rates', ['M', 'W', 'D'])) + list(wl.get('fine_rates', ['H1', 'M30', 'M15', 'M5', 'M1'])):
                    if time.time() - last.get((key, rate), 0) >= int(every.get(rate, 3600)):
                        last[(key, rate)] = time.time()
                        refreshed += watchlist.refresh(connector, conn, key, rate, self.log)
            submitted += self._watchlist_edgar(rows, wl.get('edgar') or {})
            removed = watchlist.apply_retention(wl.get('retention_days') or {}, self.log)
            rec = lists.apply_recorders(prefs, set(), self.log)
            out = {'synced': synced, 'hooks_submitted': submitted, 'bars_refreshed': refreshed,
                   'retention_deleted': removed, 'recorders': rec, 'stages': watchlist.counts()}
            if submitted or refreshed or synced.get('added') or synced.get('dropped'):
                self.log(f'watchlist: {out}')
            return out
        except Exception as exc:
            self.log(f'watchlist pass failed: {type(exc).__name__}: {exc}')
            return {'error': f'{type(exc).__name__}: {exc}'}

    def _watchlist_fallback(self, rows: list[dict], cfg: dict) -> int:
        """While the preferred stock source can't serve bars, the fallback source (Yahoo) records
        the watchlist's daily, weekly and monthly bars, so nothing goes unrecorded. Once the preferred
        source has a symbol's bars, the recorder rule turns these hooks off."""
        if not cfg.get('connection'):
            return 0
        submitted = 0
        for kind in ('stocks', 'etfs'):
            todo = sorted(r['symbol'] for r in rows if r['kind'] == kind)
            key = cfg.get(kind)
            if not todo or not key:
                continue
            for i in range(0, len(todo), 200):
                spec = {'connection': cfg['connection'], 'key': key, 'mode': 'update',
                        'grid': {'instrument': todo[i:i + 200], 'data_rate': list(cfg.get('rates', ['D', 'W', 'M']))}}
                try:
                    res = self._submit(spec, 'watchlist', skip_unchanged=True, dry_run=False)
                except Exception as exc:
                    self.log(f'watchlist fallback {key}: {type(exc).__name__}: {exc}')
                    break
                submitted += len(res['submitted'])
                for hid in res['submitted'] + res['unchanged']:
                    catalog.subscribe(catalog.PLATFORM, hid)
        return submitted

    def _watchlist_edgar(self, rows: list[dict], cfg: dict) -> int:
        """SEC financials (`facts`, e.g. "@statements") and the filings watch for every watched stock
        the SEC lists (settings watchlist "edgar"). Tickers the SEC doesn't list are skipped."""
        if not cfg:
            return 0
        conn = cfg.get('connection', 'sec_edgar')
        try:
            connector = self._connector(conn)
        except Exception as exc:
            self.log(f'watchlist edgar: {conn} unavailable: {exc}')
            return 0
        known = []
        for sym in sorted({r['symbol'] for r in rows if r['kind'] == 'stocks'}):
            try:
                connector._cik(sym)
                known.append(sym)
            except ValueError:
                pass
        submitted = 0
        for i in range(0, len(known), 200):
            chunk = known[i:i + 200]
            specs = []
            if cfg.get('facts'):
                specs.append({'connection': conn, 'key': 'facts', 'mode': 'update', 'grid': {'ticker': chunk, 'concepts': [cfg['facts']]}})
            if cfg.get('filings', True):
                specs.append({'connection': conn, 'key': 'filings', 'mode': 'update', 'grid': {'ticker': chunk}})
            for spec in specs:
                res = self._submit(spec, 'watchlist', skip_unchanged=True, dry_run=False)
                submitted += len(res['submitted'])
                for hid in res['submitted'] + res['unchanged']:
                    catalog.subscribe(catalog.PLATFORM, hid)
        return submitted

    def _move_renamed_keys(self) -> None:
        """Hooks on a key their connector no longer offers but has renamed (e.g. yahoo
        candles -> stocks.candles) move to the new key with their stored data."""
        for conn in catalog.list_connections():
            try:
                cls = registry.get(conn['connector_type'])
            except KeyError:
                continue
            moved = 0
            for h in catalog.list_hooks(conn['connection_name']):
                new_key = cls.renamed_key(h['key'], h['params'])
                if new_key and new_key != h['key']:
                    try:
                        moved += 1 if catalog.rename_hook(h['hook_id'], new_key) else 0
                    except Exception as exc:
                        self.log(f"renaming {h['hook_id']} -> {new_key} failed: {exc}")
            if moved:
                self.log(f"{conn['connection_name']}: moved {moved} hooks to renamed keys")

    # ── commands ──────────────────────────────────────────────────────────
    def handle_command(self, command: str, args: dict) -> dict:
        if command == 'add_connection':
            return self._add_connection(args['name'], args['type'], args['credentials'],
                                        bool(args.get('enabled', True)), owner=args.get('owner'),
                                        seed_id=args.get('seed_id'), seed_class=args.get('seed_class'),
                                        path_prefix=args.get('path_prefix'))
        if command == 'bots':                     # the bot manager's list
            return {'bots': bots.listing()}
        if command == 'bot_enable':
            if not args.get('name'):
                raise CommandError('bot_enable needs name (and enabled: true or false)')
            return bots.set_enabled(str(args['name']), bool(args.get('enabled', True)))
        if command == 'watchlist':
            watchlist.ensure_schema()
            return {'stocks': watchlist.listing(int(args.get('limit', 5000))), 'stages': watchlist.counts(),
                    'gate': {'ok': self._wl_gate.ok, 'reason': self._wl_gate.reason}}
        if command == 'watchlist_add':
            watchlist.ensure_schema()
            return {'added': watchlist.add(args.get('symbols') or [], 'manual', by=args.get('by'),
                                           kind=args.get('kind', 'stocks'))}
        if command == 'watchlist_remove':
            return {'removed': watchlist.remove(args.get('symbols') or [], 'manual')}
        if command == 'lists':
            lists.ensure_schema()
            return {'lists': list(lists.all_lists().values())}
        if command == 'list_create':
            lists.ensure_schema()
            lists.upsert_list(args['name'], args.get('kind', 'manual'), args.get('category'), args.get('tags'),
                              args.get('record'), description=args.get('description'))
            if args.get('symbols'):
                lists.add_members(args['name'], args['symbols'], args.get('asset_kind', 'stocks'))
            return {'list': lists.all_lists().get(args['name'])}
        if command == 'list_edit':
            try:
                return {'list': lists.edit_list(args['name'], args.get('category'), args.get('tags'),
                                                args.get('record'), args.get('description'))}
            except KeyError as exc:
                raise CommandError(str(exc)) from None
        if command == 'list_add':
            return {'added': lists.add_members(args['name'], args.get('symbols') or [], args.get('asset_kind', 'stocks'))}
        if command == 'list_remove':
            return {'removed': lists.remove_members(args['name'], args.get('symbols') or [])}
        if command == 'watchlist_pass':
            self._wl_gate.checked = 0
            return self._watchlist_pass()
        if command == 'source_errors':
            return {'errors': source_errors.recent(int(args.get('limit', 50)))}
        if command == 'trackers':          # {tracker?}: each tracker's categories and their symbols
            lists.ensure_schema()
            got = trackers.resolve(watchlist.fund_top)
            return {'trackers': {k: v for k, v in got.items() if not args.get('tracker') or k == args['tracker']}}
        if command in ('tracker_add', 'tracker_remove'):
            # {tracker, category (the fund), symbols?: [..], lists?: [..], top?: {fund: n}, category_only?: bool}
            if not args.get('tracker') or not args.get('category'):
                raise CommandError(f'{command} needs tracker and category')
            lists.ensure_schema()
            try:
                return trackers.edit(args['tracker'], args['category'], command == 'tracker_add', args.get('symbols'),
                                     args.get('lists'), args.get('top'), remove_category=bool(args.get('category_only')))
            except (KeyError, ValueError) as exc:
                raise CommandError(str(exc)) from None
        if command == 'articles_add':      # news releases from any feed: {articles: [{title, published_at, key|url, ...}]}
            rows = args.get('articles') or ([args] if args.get('title') else [])
            try:
                return {'added': articles.add(rows), 'given': len(rows)}
            except ValueError as exc:
                raise CommandError(str(exc)) from None
        if command == 'articles':          # {symbol?, kind?, event?, words?, since?, limit?, with_body?}
            keep = ('symbol', 'kind', 'event', 'words', 'since', 'limit', 'with_body')
            return {'articles': articles.search(**{k: args[k] for k in keep if k in args})}
        if command == 'remove_connection':
            try:
                n = catalog.remove_connection(args['name'], bool(args.get('cascade')))
            except ValueError as exc:
                raise CommandError(str(exc)) from None
            self._drop_connector(args['name'])
            return {'removed': args['name'], 'hooks_removed': n}
        if command == 'subscribe':
            return self._subscribe(args)
        if command == 'unsubscribe':
            return catalog.unsubscribe(args['username'], args['hook_id'])
        if command == 'storage':
            return self._storage_pass(apply=bool(args.get('apply')))
        if command == 'storage_settings':
            # saved in the database (wh_settings), then the plan is recomputed with them
            vals = {k: args[k] for k in storage.DB_KEYS if args.get(k) is not None}
            if 'budget_gb' in vals and not 1 <= float(vals['budget_gb']) <= 10_000:
                raise CommandError('budget_gb must be between 1 and 10000')
            if 'min_runway_years' in vals and float(vals['min_runway_years']) < storage.MIN_RUNWAY_YEARS:
                raise CommandError(f'min_runway_years is at least {storage.MIN_RUNWAY_YEARS:g}')
            storage.save_db_settings(vals, args.get('by'))
            return storage.public(self._storage_pass(apply=False))
        if command == 'inspect_seed':
            from hub_services.source_manager.broker.seed_source_api import inspect_seed_classes
            try:
                return {'classes': inspect_seed_classes(args['seed_id'])}
            except Exception as exc:
                raise CommandError(f'could not inspect seed: {exc}') from None
        if command == 'submit_hook':
            res = self._submit(args, args.get('submitted_by', 'command'))
            if not res['submitted'] and not res['unchanged'] and res['failed']:
                raise CommandError(f"all hooks rejected: {res['failed']}")
            return res
        if command in ('remove_hook', 'enable_hook', 'disable_hook', 'run_hook'):
            hook_id = args.get('hook_id')
            ok = {'remove_hook': lambda: catalog.remove_hook(hook_id),
                  'enable_hook': lambda: catalog.set_enabled(hook_id, True),
                  'disable_hook': lambda: catalog.set_enabled(hook_id, False),
                  'run_hook': lambda: catalog.run_now(hook_id)}[command]()
            if not ok:
                raise CommandError(f'hook {hook_id!r} not found')
            return {'hook_id': hook_id, command: True}
        raise CommandError(f'unknown command {command!r}')

    MIN_SUBSCRIBER_INTERVAL = 10

    def _subscribe(self, args: dict) -> dict:
        """A user subscribes to (connection, key, params|grid). Identical hooks are
        shared: an existing hook just gains a subscriber; a new one is validated
        (dry-run fetch) and created first."""
        username, connection = args.get('username'), args.get('connection')
        if not username or not connection or not args.get('key'):
            raise CommandError('subscribe needs username, connection and key')
        row = catalog.get_connection(connection)
        if not row:
            raise CommandError(f'connection {connection!r} does not exist')
        if row['owner_username'] not in (None, username):
            raise CommandError(f'connection {connection!r} is private to another user')
        every = args.get('every')
        if every is not None and int(every) < self.MIN_SUBSCRIBER_INTERVAL:
            raise CommandError(f'every must be at least {self.MIN_SUBSCRIBER_INTERVAL} seconds')
        params_list = catalog.expand_grid(args['grid']) if 'grid' in args else [args.get('params') or {}]
        subscribed, failed = [], []
        for params in params_list:
            hook_id = catalog.hook_id_for(connection, args['key'], params)
            if not catalog.get_hook(hook_id):
                spec = {'connection': connection, 'key': args['key'], 'params': params,
                        'mode': args.get('mode', 'update')}
                if every:
                    spec['every'] = every
                res = self._submit(spec, f'user:{username}')
                if res['failed']:
                    failed.extend(res['failed'])
                    continue
            catalog.subscribe(username, hook_id)
            subscribed.append(hook_id)
        if not subscribed and failed:
            raise CommandError(f'nothing subscribed: {failed}')
        return {'subscribed': subscribed, 'failed': failed}

    # ── the loop: one shape for every hook ────────────────────────────────
    def _per_connection_cap(self, connection: str) -> int:
        cfg = self.settings.get('connection_workers', 3)
        if isinstance(cfg, dict):
            return int(cfg.get(connection, cfg.get('default', 3)))
        return int(cfg)

    def _run_due(self) -> None:
        """Hand due hooks to a persistent pool without waiting for them, so a slow
        vendor never delays fast hooks. Each connection gets at most
        connection_workers hooks in flight; the rest wait for the next tick."""
        hooks = catalog.due_hooks(force=self.force_all)
        if self.force_all:                      # --once: run everything and wait
            with ThreadPoolExecutor(max_workers=max(1, int(self.settings.get('max_workers', 12)))) as pool:
                results = list(pool.map(self._run_hook, hooks))
            self._ran_last_tick, self._rows_last_tick = len(hooks), sum(results)
            return
        if self._pool is None:
            self._pool = ThreadPoolExecutor(max_workers=max(1, int(self.settings.get('max_workers', 12))),
                                            thread_name_prefix='hook')
        started = 0
        with self._inflight_lock:
            busy: dict[str, int] = {}
            for conn in self._inflight.values():
                busy[conn] = busy.get(conn, 0) + 1
            for h in hooks:
                conn = h['connection_name']
                if h['hook_id'] in self._inflight or busy.get(conn, 0) >= self._per_connection_cap(conn):
                    continue
                self._inflight[h['hook_id']] = conn
                busy[conn] = busy.get(conn, 0) + 1
                self._pool.submit(self._run_tracked, h)
                started += 1
        self._ran_last_tick = started

    def _run_tracked(self, h: dict) -> None:
        before = _rss_mb() if _MEMLOG else 0
        try:
            self._rows_last_tick = self._run_hook(h)
        finally:
            if _MEMLOG:
                k = f"{h['connection_name']}:{h['key']}"
                n, mb = _MEMLOG.get(k, (0, 0.0))
                _MEMLOG[k] = (n + 1, mb + _rss_mb() - before)
            with self._inflight_lock:
                self._inflight.pop(h['hook_id'], None)

    def _run_hook(self, h: dict) -> int:
        hook_id, interval = h['hook_id'], h['interval_seconds']
        try:
            connector = self._connector(h['connection_name'])
            kspec = connector.keys().get(h['key'])
            if kspec is None:
                raise RuntimeError(f"connector no longer offers key {h['key']!r}")
            data_path = h.get('data_path') or self._resolve_path(h, kspec)
            wait = market_hours.seconds_until_open(h['params'].get('session'))
            if wait:                                    # outside its session: sleep until the next open
                catalog.mark_run(hook_id, 'ok', None, 0, wait)
                return 0
            cps: dict = {}
            since = None
            if h['mode'] == 'update':
                cps = records_store.checkpoints(hook_id)
                if kspec.incremental and cps:
                    since = min(cps.values())
            out = connector.fetch_data(h['key'], h['params'], since, data_path)   # data contract enforced
            if options_store.is_chain(out):            # option chains: typed rows, not JSON per strike
                n = options_store.write(hook_id, out, h['params'].get('ticker'))
                catalog.mark_run(hook_id, 'ok', None, n, _next_in(h, interval))
                if h['last_status'] not in (None, 'ok'):
                    self.log(f'{hook_id}: recovered')
                return n
            rows = records_store.normalize(out, h['output_kind'])
            if h['mode'] == 'update':
                if not kspec.revisable:      # a revisable key sends its whole history; changed rows are rewritten
                    rows = [r for r in rows if r[2] is None or cps.get(r[0]) is None or r[2] > cps[r[0]]]
                run_key = ''
            else:
                run_key = _now().isoformat()
            n = records_store.write(hook_id, rows, run_key, revise=kspec.revisable)
            # A little jitter keeps hooks that started together from staying bunched.
            catalog.mark_run(hook_id, 'ok', None, n, _next_in(h, interval))
            if n:
                self.log(f'{hook_id}: +{n}')
            elif h['last_status'] not in (None, 'ok'):
                self.log(f'{hook_id}: recovered')
            return n
        except DataContractError as exc:
            status, err = 'invalid_output', str(exc)
            source_errors.flag('run', exc.violations, h['connection_name'], hook_id)
        except InvalidOutput as exc:
            status, err = 'invalid_output', str(exc)
            source_errors.flag('run', [(h.get('data_path') or hook_id, str(exc))], h['connection_name'], hook_id)
        except Exception as exc:
            status, err = 'error', f'{type(exc).__name__}: {exc}'
            self._connectors.pop(h['connection_name'], None)
        catalog.mark_run(hook_id, status, err[:2000], 0, interval)
        if h['last_status'] != status or h['last_error'] != err[:2000]:
            self.log(f'{hook_id}: {status} — {err}')
        return 0


    # ── data paths ────────────────────────────────────────────────────────
    def _resolve_path(self, h: dict, kspec) -> str:
        path = kspec.resolve_path(h['params'], catalog.path_prefix_for(catalog.get_connection(h['connection_name'])))
        catalog.set_data_path(h['hook_id'], path)
        return path

    def _backfill_paths(self) -> None:
        """Give hooks created before data paths existed (user subscriptions, seed
        sources) their path; flag any that would overlap another hook."""
        n = 0
        for h in catalog.list_hooks():
            if h.get('data_path'):
                continue
            try:
                kspec = self._connector(h['connection_name']).keys().get(h['key'])
                if kspec is None:
                    continue
                path = kspec.resolve_path(h['params'], catalog.path_prefix_for(catalog.get_connection(h['connection_name'])))
                clash = catalog.path_conflict(path, h['hook_id'])
                if clash:
                    source_errors.flag('connection', [(path, f'overlaps {clash}')], h['connection_name'], h['hook_id'])
                    continue
                catalog.set_data_path(h['hook_id'], path)
                n += 1
            except Exception as exc:
                self.log(f"data path for {h['hook_id']} not set: {exc}")
        if n:
            self.log(f'data paths backfilled for {n} hooks')


def main() -> None:
    ap = argparse.ArgumentParser(description='Warehouse source manager (source catalog hooks).')
    ap.add_argument('--once', action='store_true', help='run every enabled hook once and exit')
    args = ap.parse_args()
    daemon = SourceManager()
    daemon.force_all = args.once
    daemon.run(once=args.once)


if __name__ == '__main__':
    main()
