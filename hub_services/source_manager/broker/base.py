"""The single data hook-up contract every source connector implements.

A hook is (connection, key, params). Every key declares a `path` template, and
the hook's output is mounted in the data tree at  data/<prefix>/<path filled with params>,
e.g. KeySpec(path='fx/{instrument}/{data_rate}') -> data/fx/EUR_USD/M5. That is the
same tree a DataCapsule holds (super_classes/data_tree.py, vendored in seed_runtime).

fetch() may return ONLY:
  - a pd.Series                      -> output_kind 'series'
  - a pd.DataFrame                   -> output_kind 'frame'
  - a collection of DataFrames       -> output_kind 'frames' (a branch: nested
    dict[str, DataFrame | dict ...]; a list/tuple of DataFrames is keyed "0", "1", ...)
and every terminal must carry time (tz-aware DatetimeIndex, unique, ascending).

One source, one connector: a source with several areas (Yahoo's stocks, ETFs,
currencies, crypto and options) is a CompositeConnector made of SubApis, so a
person sees one "yahoo" connection whose keys read <area>.<key>
(stocks.candles, crypto.candles, options.chain, ...). Each SubApi is a small
class with its own keys() and fetch(); the composite routes to it.
The source manager only ever calls fetch_data(), which enforces this: any key
that ends in something else (a float, dict of floats, list, string, None, ...)
raises DataContractError, is flagged to the source error log, and nothing is stored.
"""
from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from datetime import datetime
import os
import re
import sys
from typing import Callable, Union

import pandas as pd

_RUNTIME = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), 'seed_runtime')
if _RUNTIME not in sys.path:
    sys.path.append(_RUNTIME)
from super_classes import data_tree  # noqa: E402  (vendored engine contract)
from super_classes.data_tree import DataContractError  # noqa: E402,F401

DataOut = Union[pd.Series, pd.DataFrame, dict, list, tuple]
OUTPUT_KINDS = ('series', 'frame', 'frames')


@dataclass
class KeySpec:
    output_kind: str
    params: dict = field(default_factory=dict)          # name -> type or tuple of types
    incremental: bool = False                          # fetch() honours `since`
    default_interval: Union[int, Callable[[dict], int]] = 300
    description: str = ''
    path: str = ''                                     # e.g. 'fx/{instrument}/{data_rate}' (required)
    optional: dict = field(default_factory=dict)       # name -> type, params a hook may leave out
    revisable: bool = False                            # past rows change (e.g. revised economic data): each run rewrites them

    def __post_init__(self) -> None:
        if self.output_kind not in OUTPUT_KINDS:
            raise ValueError(f'output_kind must be one of {OUTPUT_KINDS}')

    def path_errors(self) -> list[str]:
        """Problems with the declared path template (checked when a connection is added)."""
        if not self.path:
            return ['no path declared — every key must say where it mounts under data/']
        errors = []
        for name in re.findall(r'{(\w+)}', self.path):
            if name not in self.params:
                errors.append(f'path placeholder {{{name}}} is not a param')
        sample = re.sub(r'{\w+}', 'x', self.path)
        try:
            data_tree.split_path(sample)
        except DataContractError as exc:
            errors.append(str(exc))
        if sample.split('/')[0] == data_tree.ROOT:
            errors.append("path is relative to data/ — don't start it with 'data'")
        return errors

    def resolve_path(self, params: dict, prefix: str = '') -> str:
        """data/<prefix>/<path with params filled in>."""
        filled = re.sub(r'{(\w+)}', lambda m: data_tree.safe_segment(params[m.group(1)]), self.path)
        return data_tree.join_path(data_tree.split_path('/'.join(p for p in (prefix, filled) if p)))

    def interval_for(self, params: dict) -> int:
        d = self.default_interval
        return int(d(params) if callable(d) else d)

    def validate_params(self, params: dict) -> list[str]:
        errors = []
        for name, typ in self.params.items():
            if name not in params:
                errors.append(f'missing param {name!r}')
            elif not isinstance(params[name], typ):
                want = typ.__name__ if isinstance(typ, type) else '/'.join(t.__name__ for t in typ)
                errors.append(f'param {name!r} must be {want}')
        for name, typ in self.optional.items():
            if name in params and not isinstance(params[name], typ):
                want = typ.__name__ if isinstance(typ, type) else '/'.join(t.__name__ for t in typ)
                errors.append(f'param {name!r} must be {want}')
        for name in params:
            if name not in self.params and name not in self.optional:
                errors.append(f'unexpected param {name!r}')
        return errors


def point_in_time(available: pd.Series, period: pd.Series, frame: pd.DataFrame) -> pd.DataFrame:
    """Index `frame` by when each row became public (`available`, tz-aware), so a
    DataCapsule never shows a value before it was released. Adds `period` (the
    period the value describes) as epoch seconds. Rows released together (one
    filing / one vintage) are ordered by period and offset by microseconds to keep
    the index unique."""
    df = frame.copy()
    # total_seconds(), not astype(int64): pandas may store s/us/ns resolution.
    df['period'] = (pd.to_datetime(period, utc=True) - pd.Timestamp(0, tz='UTC')).dt.total_seconds()
    df['_avail'] = pd.to_datetime(available, utc=True)
    df = df.sort_values(['_avail', 'period'], kind='stable')
    offset = pd.to_timedelta(df.groupby('_avail').cumcount(), unit='us')
    df.index = pd.DatetimeIndex(df['_avail'] + offset, name='available')
    return df.drop(columns='_avail')


class SourceConnector(ABC):
    connector_type: str = ''

    def __init__(self, credentials: dict) -> None:
        self.credentials = credentials or {}

    @abstractmethod
    def keys(self) -> dict[str, KeySpec]:
        """Every key this connector can serve, with its params/output contract."""

    @abstractmethod
    def fetch(self, key: str, params: dict, since: datetime | None) -> DataOut:
        """Return a Series, a DataFrame, or a collection of DataFrames. Must raise
        on failure — never return placeholder/synthetic data."""

    def key_errors(self) -> dict[str, list[str]]:
        """{key: [problems]} for keys whose declared path is missing or malformed."""
        return {k: errs for k, spec in self.keys().items() if (errs := spec.path_errors())}

    def fetch_data(self, key: str, params: dict, since: datetime | None, path: str) -> DataOut:
        """The only way the source manager reads a connector: fetch(), then enforce
        the data contract at `path`. Raises DataContractError listing every
        offending path (e.g. data/macro/x/value: ends in float)."""
        out = self.fetch(key, params, since)
        if isinstance(out, dict) and not out:
            spec = self.keys().get(key)
            if since is not None or (spec is not None and spec.incremental):
                return out         # an incremental key with nothing (new) to record yet, e.g. a company that files no 8-Ks
        problems = data_tree.violations(out, data_tree.split_path(path))
        problems += [(p, m) for p, m in _tz_problems(out, data_tree.split_path(path))]
        if problems:
            raise DataContractError(problems)
        return out

    @classmethod
    def growth_per_year(cls, key: str, params: dict) -> float | None:
        """Expected stored rows per year for a hook (used by the storage planner
        to project disk use). None = unknown; the planner measures it instead."""
        return None

    @classmethod
    def renamed_key(cls, key: str, params: dict) -> str | None:
        """The current name of a key this connector used to offer, or None. The source
        manager moves stored hooks (and their data) to it at startup instead of
        letting them fail with "no longer offers key"."""
        return None

    def close(self) -> None:
        pass


class SubApi:
    """One area of a source (e.g. Yahoo's options): its keys and how to fetch them.
    Lives inside a CompositeConnector, which names its keys '<name>.<key>'."""
    name: str = ''

    def __init__(self, parent: 'CompositeConnector') -> None:
        self.parent = parent

    def keys(self) -> dict[str, KeySpec]:
        raise NotImplementedError

    def fetch(self, key: str, params: dict, since: datetime | None) -> DataOut:
        raise NotImplementedError

    @classmethod
    def growth_per_year(cls, key: str, params: dict) -> float | None:
        return None


class CompositeConnector(SourceConnector):
    """Several SubApis of one source wrapped into one connector (one connection,
    one set of credentials). Keys are '<area>.<key>'."""
    sub_apis: tuple[type[SubApi], ...] = ()

    def __init__(self, credentials: dict) -> None:
        super().__init__(credentials)
        self.areas = {cls.name: cls(self) for cls in self.sub_apis}

    def keys(self) -> dict[str, KeySpec]:
        return {f'{name}.{key}': spec for name, area in self.areas.items() for key, spec in area.keys().items()}

    def fetch(self, key: str, params: dict, since: datetime | None) -> DataOut:
        name, _, sub_key = key.partition('.')
        area = self.areas.get(name)
        if area is None or not sub_key:
            raise KeyError(f'{self.connector_type} has no key {key!r}; areas: {sorted(self.areas)}')
        return area.fetch(sub_key, params, since)

    @classmethod
    def growth_per_year(cls, key: str, params: dict) -> float | None:
        name, _, sub_key = key.partition('.')
        for area in cls.sub_apis:
            if area.name == name:
                return area.growth_per_year(sub_key, params)
        return None


def _tz_problems(out, at: tuple) -> list[tuple[str, str]]:
    """Hub data is UTC: every terminal's DatetimeIndex must be timezone-aware."""
    found = []
    if isinstance(out, (pd.Series, pd.DataFrame)):
        if isinstance(out.index, pd.DatetimeIndex) and out.index.tz is None and len(out):
            found.append((data_tree.join_path(at), 'DatetimeIndex must be timezone-aware (UTC)'))
        return found
    branch = data_tree.as_branch(out)
    if isinstance(branch, dict):
        for k, v in branch.items():
            found += _tz_problems(v, at + (str(k),))
    return found
