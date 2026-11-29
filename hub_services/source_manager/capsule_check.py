"""Dry-run proof that a hook's output works in the engine's DataCapsule.

fetch_data() has already enforced the data contract (every key ends in a
Series/DataFrame with sorted, unique, tz-aware time). This goes one step
further with the real engine class (vendored in seed_runtime/super_classes/):
  - the output mounts at the hook's data path (data/<prefix>/<key path>);
  - nothing is stamped more than a day in the future (rows must be stamped when
    the data became available, not by the period they describe);
  - every terminal, sliced before / inside / after its data, shows exactly the
    rows at or before each date.
"""
from __future__ import annotations

import os
import sys
from datetime import datetime, timedelta, timezone

import pandas as pd

_RUNTIME = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'seed_runtime')
if _RUNTIME not in sys.path:
    sys.path.append(_RUNTIME)
from super_classes.data_capsule import DataCapsule  # noqa: E402  (vendored engine class)
from super_classes.data_tree import DataContractError  # noqa: E402

FUTURE_TOLERANCE = timedelta(days=1)


def check(out, data_path: str) -> None:
    """Raise DataContractError [(path, problem)] if `out` fails in a DataCapsule at `data_path`."""
    if isinstance(out, dict) and not out:
        return                     # nothing new since the last run
    cap = DataCapsule(timezone='UTC')
    cap.mount(data_path, out)
    limit = pd.Timestamp(datetime.now(timezone.utc) + FUTURE_TOLERANCE)
    problems = []
    for path, leaf in cap.leaves(data_path):
        if len(leaf) == 0:
            continue
        idx = leaf.index
        if idx.max() > limit:
            problems.append((path, f'timestamp {idx.max()} is in the future — stamp rows when the data '
                                   f'became available, not by the period they describe'))
            continue
        for at in (idx[0] - pd.Timedelta(seconds=1), idx[len(idx) // 2], idx[-1]):
            got = len(cap.slice(at)[path])
            want = int((idx <= at).sum())
            if got != want:
                problems.append((path, f'DataCapsule trim at {at} kept {got} rows, expected {want}'))
                break
    if problems:
        raise DataContractError(problems)
