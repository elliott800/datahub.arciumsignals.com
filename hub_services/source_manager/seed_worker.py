"""Isolated worker that runs a user seed's source API (package/primary/source_apis).

Started by SeedSourceConnector as its own process: user-uploaded code never
runs inside source_manager and never gets database access. One JSON request
per stdin line, one JSON response per line on the original stdout; anything
the seed prints goes to stderr.

    python seed_worker.py --seed-root <dir containing seed/>

Requests:
  {"op": "classes"}                                         -> {"ok", "classes": ["module:Class", ...]}
  {"op": "init", "class": "module:Class", "kwargs": {...}}   -> {"ok"}
  {"op": "candles", "instrument", "data_rate", "periods"}    -> {"ok", "frame": <DataFrame JSON, UTC times>}
"""
from __future__ import annotations

import argparse
import importlib
import inspect
import json
import os
import pkgutil
import sys
import traceback

_RUNTIME = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'seed_runtime')


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument('--seed-root', required=True)
    a = ap.parse_args()

    proto = sys.stdout
    sys.stdout = sys.stderr          # seed code prints must not corrupt the protocol
    sys.path[:0] = [a.seed_root, _RUNTIME]

    import pandas as pd
    from super_classes.source_api_connector import SourceApiConnector

    instance = None
    pkg_name = 'seed.package.primary.source_apis'

    def reply(obj):
        proto.write(json.dumps(obj) + '\n')
        proto.flush()

    def find_classes():
        pkg = importlib.import_module(pkg_name)
        found = []
        for mod in pkgutil.iter_modules(pkg.__path__):
            try:
                module = importlib.import_module(f'{pkg_name}.{mod.name}')
            except Exception as exc:
                print(f'[seed_worker] skip {mod.name}: {exc}')
                continue
            for name, obj in inspect.getmembers(module, inspect.isclass):
                if (issubclass(obj, SourceApiConnector) and obj is not SourceApiConnector
                        and obj.__module__ == module.__name__ and not inspect.isabstract(obj)):
                    params = [p for p in inspect.signature(obj.__init__).parameters if p != 'self']
                    found.append({'class': f'{mod.name}:{name}', 'params': params})
        return found

    for line in sys.stdin:
        try:
            req = json.loads(line)
            op = req.get('op')
            if op == 'classes':
                reply({'ok': True, 'classes': find_classes()})
            elif op == 'init':
                module_name, class_name = req['class'].split(':', 1)
                cls = getattr(importlib.import_module(f'{pkg_name}.{module_name}'), class_name)
                if not issubclass(cls, SourceApiConnector):
                    raise TypeError(f'{req["class"]} is not a SourceApiConnector')
                instance = cls(**(req.get('kwargs') or {}))
                reply({'ok': True})
            elif op == 'candles':
                if instance is None:
                    raise RuntimeError('not initialised')
                df = instance.get_candle_history(req['instrument'], req['data_rate'], int(req['periods']))
                if df is None or 'time' not in df.columns:
                    raise ValueError('source returned no time column')
                tz = getattr(instance, '_timezone', None) or 'UTC'
                times = pd.to_datetime(df['time'])
                times = times.dt.tz_localize(tz) if times.dt.tz is None else times
                out = df.drop(columns=['time']).copy()
                out.index = pd.DatetimeIndex(times.dt.tz_convert('UTC'), name='time')
                reply({'ok': True, 'frame': out.to_json(orient='split', date_format='iso', date_unit='ns')})
            else:
                reply({'ok': False, 'error': f'unknown op {op!r}'})
        except Exception as exc:
            print(traceback.format_exc())
            reply({'ok': False, 'error': f'{type(exc).__name__}: {exc}'})
    return 0


if __name__ == '__main__':
    sys.exit(main())
