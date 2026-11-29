# Vendored from the silo engine (primary/super_classes/data_tree.py). Keep identical.
"""The data contract shared by source APIs, the DataCapsule and the hub's source manager.

All data lives under one root key, ``data``. Below it is a tree of string keys
that can be walked; every branch ends in a pandas object:

    data
      levels/EUR_USD              -> DataFrame   (the trader's working bars)
      fx/EUR_USD/M5               -> DataFrame   (hub candles)
      macro/fred/DGS10            -> DataFrame   [value, period]
      fundamentals/AAPL/income    -> DataFrame   (a collection of frames is a branch)
      engine/vol_weights          -> DataFrame

Rules (checked by ``violations``):
  - a branch is a non-empty mapping with string keys made of letters, digits and _ . + -
    (a list/tuple of DataFrames is accepted and becomes keys "0", "1", ...);
  - a terminal must be a pandas Series or DataFrame. Anything else a key ends in —
    a float, a dict of floats, a list, a string, None, an ndarray — is a violation;
  - a terminal must carry time: a DatetimeIndex, or a ``time`` column (or the
    capsule's time_col), unique and ascending, so a DataCapsule can trim it.

The same file is vendored in the silo engine (primary/super_classes/) and the hub
(hub_services/source_manager/seed_runtime/super_classes/). Keep the copies identical.
"""
from __future__ import annotations

import re
from collections.abc import Mapping

import pandas as pd

ROOT = 'data'
SEP = '/'
_SEGMENT = re.compile(r'^[A-Za-z0-9_.+-]+$')


class DataContractError(ValueError):
    """Raised when data breaks the contract; `.violations` is [(path, problem), ...]."""

    def __init__(self, violations: list[tuple[str, str]]):
        self.violations = list(violations)
        shown = '; '.join(f'{p}: {m}' for p, m in self.violations[:5])
        more = f' (+{len(self.violations) - 5} more)' if len(self.violations) > 5 else ''
        super().__init__(f'data contract violated — {shown}{more}')


# ── paths ────────────────────────────────────────────────────────────────────

def split_path(path) -> tuple[str, ...]:
    """'data/fx/EUR_USD' or ('data', 'fx', 'EUR_USD') -> ('fx', 'EUR_USD') (root dropped).
    Raises DataContractError for an empty or malformed path."""
    parts = tuple(p for p in (path.split(SEP) if isinstance(path, str) else path) if p != '')
    if parts and parts[0] == ROOT:
        parts = parts[1:]
    bad = [p for p in parts if not isinstance(p, str) or not _SEGMENT.match(p)]
    if bad:
        raise DataContractError([(join_path(parts), f'bad path segment(s) {bad!r} — use letters, digits, _ . + -')])
    return parts


def join_path(parts) -> str:
    return SEP.join((ROOT, *[str(p) for p in parts]))


def safe_segment(value) -> str:
    """Make a param value usable as one path segment."""
    if isinstance(value, (list, tuple)):
        value = '+'.join(map(str, value))
    seg = re.sub(r'[^A-Za-z0-9_.+-]', '_', str(value))
    return seg or '_'


# ── shape ────────────────────────────────────────────────────────────────────

def as_branch(obj):
    """A list/tuple of DataFrames is a branch keyed "0", "1", ...; mappings pass through."""
    if isinstance(obj, (list, tuple)) and obj and all(isinstance(v, pd.DataFrame) for v in obj):
        return {str(i): v for i, v in enumerate(obj)}
    return obj


def is_terminal(obj) -> bool:
    return isinstance(obj, (pd.Series, pd.DataFrame))


def _time_problem(obj, time_col: str) -> str | None:
    if len(obj) == 0:
        return None
    if isinstance(obj.index, pd.DatetimeIndex):
        idx = obj.index
    elif isinstance(obj, pd.DataFrame) and time_col in obj.columns:
        col = pd.to_datetime(obj[time_col], errors='coerce')
        if col.isna().any():
            return f'{time_col!r} column has unparseable or missing times'
        idx = pd.DatetimeIndex(col)
    else:
        return f'no time: needs a DatetimeIndex or a {time_col!r} column'
    if not idx.is_unique:
        return 'times are not unique'
    if not idx.is_monotonic_increasing:
        return 'times are not sorted ascending'
    return None


def violations(obj, path=(), time_col: str = 'time', require_time: bool = True) -> list[tuple[str, str]]:
    """Every contract violation in `obj` (a terminal or a branch), as (path, problem)."""
    parts = split_path(path) if not isinstance(path, tuple) else path
    found: list[tuple[str, str]] = []

    def visit(node, at: tuple[str, ...]) -> None:
        node = as_branch(node)
        if is_terminal(node):
            if require_time:
                problem = _time_problem(node, time_col)
                if problem:
                    found.append((join_path(at), problem))
            return
        if isinstance(node, Mapping):
            if not node:
                found.append((join_path(at), 'empty branch — every key must end in a Series or DataFrame'))
                return
            for k, v in node.items():
                if not isinstance(k, str) or not _SEGMENT.match(k):
                    found.append((join_path(at), f'key {k!r} is not a valid path segment'))
                    continue
                visit(v, at + (k,))
            return
        found.append((join_path(at), f'ends in {type(node).__name__} — every key must end in a '
                                      f'Series, DataFrame or collection of DataFrames'))

    visit(obj, parts)
    return found


def check(obj, path=(), time_col: str = 'time', require_time: bool = True) -> None:
    v = violations(obj, path, time_col, require_time)
    if v:
        raise DataContractError(v)


# ── tree operations ──────────────────────────────────────────────────────────

def walk(tree: Mapping, path):
    """Follow `path` down `tree` (the mapping under the root). KeyError names the
    first missing segment; walking past a terminal is an error, not a silent miss."""
    node = tree
    parts = split_path(path)
    for i, key in enumerate(parts):
        if is_terminal(node):
            raise KeyError(f'{join_path(parts[:i])} is a {type(node).__name__}; cannot walk into it')
        node = as_branch(node)
        if not isinstance(node, Mapping) or key not in node:
            raise KeyError(f'{join_path(parts[:i + 1])} does not exist')
        node = node[key]
    return node


def mount(tree: dict, path, value, time_col: str = 'time') -> None:
    """Place `value` (terminal or branch) at `path`, creating branches as needed.
    Refuses values that break the contract and paths that run through a terminal."""
    parts = split_path(path)
    if not parts:
        raise DataContractError([(ROOT, 'cannot replace the data root; mount below it')])
    check(value, parts, time_col)
    node = tree
    for i, key in enumerate(parts[:-1]):
        nxt = node.get(key)
        if nxt is None:
            nxt = node[key] = {}
        elif is_terminal(nxt):
            raise DataContractError([(join_path(parts[:i + 1]),
                                      f'is a {type(nxt).__name__}; cannot mount {join_path(parts)} inside it')])
        node = nxt
    existing = node.get(parts[-1])
    if isinstance(existing, Mapping) and is_terminal(value):
        raise DataContractError([(join_path(parts), 'is a branch; mounting a terminal would hide its children')])
    node[parts[-1]] = as_branch(value)


def unmount(tree: dict, path) -> None:
    parts = split_path(path)
    parent = walk(tree, parts[:-1]) if len(parts) > 1 else tree
    parent.pop(parts[-1], None)


def leaves(tree: Mapping, path=()):
    """Yield (path, terminal) for every terminal at or below `path`."""
    parts = split_path(path) if not isinstance(path, tuple) else path
    try:
        start = walk(tree, parts) if parts else tree
    except KeyError:
        return
    stack = [(parts, start)]
    while stack:
        at, node = stack.pop()
        node = as_branch(node)
        if is_terminal(node):
            yield join_path(at), node
        elif isinstance(node, Mapping):
            for k in sorted(node, reverse=True):
                stack.append((at + (k,), node[k]))
