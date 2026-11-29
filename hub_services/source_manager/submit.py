"""Submit and manage source-catalog hooks.

Every change goes through a source_manager control command (validated by the
daemon, including a dry-run fetch). If the daemon isn't running, the same
command is executed in-process.

Examples:
  python hub_services/source_manager/submit.py connection add --name oanda_practice --type oanda --credentials hub.settings:oanda
  python hub_services/source_manager/submit.py add --connection oanda_practice --key candles \
      --params "{\"instrument\":\"EUR_USD\",\"data_rate\":\"M5\"}" --mode update --every 60
  python hub_services/source_manager/submit.py add --connection oanda_practice --key candles \
      --grid "{\"instrument\":[\"EUR_USD\",\"GBP_USD\"],\"data_rate\":\"*\"}"
  python hub_services/source_manager/submit.py list
  python hub_services/source_manager/submit.py run|enable|disable|remove <hook_id>
  python hub_services/source_manager/submit.py status
  python hub_services/source_manager/submit.py storage [--apply]   # 5-year projection / prune now
  python hub_services/source_manager/submit.py errors              # data-contract violations
"""
from __future__ import annotations

import argparse
import json
import os
import sys

_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if _ROOT not in sys.path:
    sys.path.insert(0, _ROOT)

from hub_services.common import ipc, pg  # noqa: E402
from hub_services.common.daemon import send_command  # noqa: E402
from hub_services.source_manager import catalog  # noqa: E402
from hub_services.source_manager.source_manager import SourceManager  # noqa: E402


def _json_arg(text: str | None, name: str):
    if text is None:
        return None
    try:
        return json.loads(text)
    except json.JSONDecodeError as exc:
        sys.exit(f'--{name} is not valid JSON: {exc}')


def _send(command: str, args: dict, timeout: float) -> int:
    row = send_command(SourceManager, command, args, requested_by='cli', timeout=timeout)
    ok = row and row['status'] == 'done'
    print(f"{command}: {row['status'] if row else 'no result'}")
    print(json.dumps((row or {}).get('result'), indent=2, default=str))
    return 0 if ok else 1


def _fmt(dt) -> str:
    return dt.strftime('%Y-%m-%d %H:%M:%S') if dt else '-'


def main() -> int:
    ap = argparse.ArgumentParser(description='Manage source_manager hooks.')
    ap.add_argument('--timeout', type=float, default=900.0)
    sub = ap.add_subparsers(dest='cmd', required=True)

    conn = sub.add_parser('connection').add_subparsers(dest='action', required=True)
    c_add = conn.add_parser('add')
    c_add.add_argument('--name', required=True)
    c_add.add_argument('--type', required=True, help='connector type, e.g. oanda')
    c_add.add_argument('--credentials', required=True, help='e.g. hub.settings:oanda')
    c_add.add_argument('--disabled', action='store_true')
    c_rm = conn.add_parser('remove')
    c_rm.add_argument('--name', required=True)
    c_rm.add_argument('--cascade', action='store_true', help='also remove its hooks')
    conn.add_parser('list')

    add = sub.add_parser('add', help='submit hook(s)')
    add.add_argument('--connection', required=True)
    add.add_argument('--key', required=True)
    add.add_argument('--params', help='JSON object of params')
    add.add_argument('--grid', help='JSON object; list values expand, data_rate "*" = all 20 rates')
    add.add_argument('--mode', choices=catalog.MODES, default='update')
    add.add_argument('--every', type=int, help='seconds between runs (default: key default)')
    add.add_argument('--output-kind', choices=('series', 'frame', 'frames'))
    add.add_argument('--disabled', action='store_true')

    for name in ('remove', 'enable', 'disable', 'run'):
        sub.add_parser(name).add_argument('hook_id')

    lst = sub.add_parser('list')
    lst.add_argument('--connection')
    sub.add_parser('status')
    err = sub.add_parser('errors', help='recent data-contract violations (the source error log)')
    err.add_argument('--limit', type=int, default=30)
    sto = sub.add_parser('storage', help='5-year storage projection and retention plan')
    sto.add_argument('--apply', action='store_true', help='also prune to the plan now')

    a = ap.parse_args()
    pg.ensure_schema()

    if a.cmd == 'connection':
        if a.action == 'add':
            return _send('add_connection', {'name': a.name, 'type': a.type,
                                            'credentials': a.credentials, 'enabled': not a.disabled}, a.timeout)
        if a.action == 'remove':
            return _send('remove_connection', {'name': a.name, 'cascade': a.cascade}, a.timeout)
        for r in catalog.list_connections():
            print(f"{r['connection_name']:<24} {r['connector_type']:<10} {r['credentials_ref']:<30} "
                  f"{'enabled' if r['enabled'] else 'disabled'}")
        return 0

    if a.cmd == 'add':
        spec = {'connection': a.connection, 'key': a.key, 'mode': a.mode,
                'enabled': not a.disabled, 'submitted_by': 'cli'}
        params, grid = _json_arg(a.params, 'params'), _json_arg(a.grid, 'grid')
        if params is not None:
            spec['params'] = params
        if grid is not None:
            spec['grid'] = grid
        if a.every:
            spec['every'] = a.every
        if a.output_kind:
            spec['output_kind'] = a.output_kind
        return _send('submit_hook', spec, a.timeout)

    if a.cmd in ('remove', 'enable', 'disable', 'run'):
        return _send(f'{a.cmd}_hook', {'hook_id': a.hook_id}, a.timeout)

    if a.cmd == 'list':
        rows = catalog.list_hooks(a.connection)
        print(f"{'hook_id':<48} {'mode':<7} {'every':>6} {'on':<3} {'status':<15} {'rows':>6}  last_run")
        for r in rows:
            print(f"{r['hook_id']:<48} {r['mode']:<7} {r['interval_seconds']:>6} "
                  f"{'y' if r['enabled'] else 'n':<3} {(r['last_status'] or '-'):<15} "
                  f"{(r['last_rows'] if r['last_rows'] is not None else '-'):>6}  {_fmt(r['last_run_at'])}")
        print(f'{len(rows)} hooks')
        return 0

    if a.cmd == 'errors':
        from hub_services.source_manager import source_errors
        rows = source_errors.recent(a.limit)
        for r in reversed(rows):
            print(f"{r['at']:%Y-%m-%d %H:%M:%S}  {r['stage']:<10} {r['connection_name'] or '-':<16} "
                  f"{r['data_path'] or '-'}  {r['problem']}")
        print(f'{len(rows)} entries (also in hub_services/source_manager/source_errors.log)')
        return 0

    if a.cmd == 'storage':
        row = send_command(SourceManager, 'storage', {'apply': a.apply}, requested_by='cli', timeout=a.timeout)
        p = (row or {}).get('result') or {}
        if not row or row['status'] != 'done':
            print(json.dumps(p, indent=2, default=str))
            return 1
        keep = p['keep_rows']
        print(f"budget {p['budget_gb']} GB ({p['usable_gb']} GB usable)  horizon {p['horizon_years']:g} y  "
              f"db now {p['db_gb_now']} GB  other tables {p['other_gb']} GB")
        print(f"projected at horizon: {p['projected_gb']} GB with keep_rows="
              f"{'all' if keep is None else keep}  (unlimited would be {p['projected_gb_if_unlimited']} GB)"
              f"{'  ** OVER BUDGET **' if p['over_budget'] else ''}")
        rw = p.get('runway_years')
        print(f"growth {p.get('gb_per_year')} GB/year  runway {'100+' if rw is None else rw} years "
              f"(minimum {p.get('min_runway_years')})")
        if p.get('warning'):
            print(f"** {p['warning']} **")
        print(f"bytes/row {p['bytes_per_row']}  streams {p['streams']}"
              + (f"  pruned {p['pruned_rows']}" if 'pruned_rows' in p else ''))
        print()
        print(f"{'connection':<26}{'streams':>8}{'trimmed':>8}{'rows now':>14}{'rows @horizon':>15}{'GB @horizon':>12}{'GB/year':>9}")
        for name, b in sorted(p['by_connection'].items()):
            print(f"{name:<26}{b['streams']:>8}{b['trimmed_streams']:>8}{b['rows_now']:>14,}"
                  f"{b['rows_projected']:>15,}{b['gb_projected']:>12}{b.get('gb_per_year', 0):>9}")
        return 0

    state = ipc.read_state(SourceManager.process_name)
    print(json.dumps({'process': state, 'catalog': catalog.status_counts()}, indent=2, default=str))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
