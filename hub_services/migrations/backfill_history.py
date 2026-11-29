"""One-time: re-read a source's full history into hooks that already have bars.

A hook in update mode only asks its source for bars after the last one stored, so
history older than its first load (e.g. Yahoo's old 20-year first load) never
arrives. This fetches each hook's whole history once and stores the missing bars;
bars already stored are left as they are (inserts skip existing timestamps).

Runs beside the source manager. Slow on purpose: one hook at a time with a pause.

    python hub_services/migrations/backfill_history.py --connection yahoo --key stocks.candles --key etfs.candles
    python hub_services/migrations/backfill_history.py ... --dry-run     # list the hooks only
"""
from __future__ import annotations

import argparse
import os
import sys
import time

_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if _ROOT not in sys.path:
    sys.path.insert(0, _ROOT)

from hub_services.source_manager import catalog, records_store  # noqa: E402
from hub_services.source_manager.source_manager import SourceManager  # noqa: E402


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument('--connection', required=True)
    ap.add_argument('--key', action='append', required=True, help='repeat for several keys')
    ap.add_argument('--pause', type=float, default=3.0, help='seconds between hooks')
    ap.add_argument('--dry-run', action='store_true')
    a = ap.parse_args()

    sm = SourceManager()
    connector = sm._connector(a.connection)
    hooks = [h for h in catalog.list_hooks(a.connection)
             if h['key'] in a.key and h['enabled'] and h['mode'] == 'update']
    print(f'{len(hooks)} hooks on {a.connection} {a.key}', flush=True)
    total = failed = 0
    for i, h in enumerate(hooks, 1):
        if a.dry_run:
            print(h['hook_id'])
            continue
        try:
            kspec = connector.keys()[h['key']]
            data_path = h.get('data_path') or sm._resolve_path(h, kspec)
            out = connector.fetch_data(h['key'], h['params'], None, data_path)
            n = records_store.write(h['hook_id'], records_store.normalize(out, h['output_kind']), '')
            total += n
            print(f'[{i}/{len(hooks)}] {h["hook_id"]}: +{n}', flush=True)
        except Exception as exc:
            failed += 1
            print(f'[{i}/{len(hooks)}] {h["hook_id"]}: failed {type(exc).__name__}: {exc}', flush=True)
        time.sleep(a.pause)
    print(f'done: +{total} bars, {failed} failed', flush=True)
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
