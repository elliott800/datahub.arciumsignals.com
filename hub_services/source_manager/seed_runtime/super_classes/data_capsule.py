# Vendored from the silo engine (primary/super_classes/data_capsule.py). Keep identical.
import logging

import numpy as np
import pandas as pd

from super_classes import data_tree
from super_classes.data_tree import DataContractError

_log = logging.getLogger('arcium.data_contract')

LEVELS = 'data/levels'      # the trader's working bars, one DataFrame per instrument
ENGINE = 'data/engine'      # engine-computed tables (backtest vol weights, leverage, ...)


class DataCapsule:
    """
    Point-in-time container for ALL data, under one root key: ``data``.

    Every branch below ``data`` is walked by path and ends in a Series or
    DataFrame (see super_classes/data_tree.py for the contract). Writes go
    through mount(), which refuses anything that breaks the contract — a key
    ending in a float, dict, list, string, or a frame without time.

    Setting .release_date trims every terminal to rows at or before that time —
    O(log n) binary search, no copying. Times are compared in the capsule's
    timezone: naive times are taken as already in it; tz-aware data (e.g. hub
    data in UTC) is converted first, so trader bars and hub data line up.

    Usage
    -----
        cap = DataCapsule()
        cap.mount('data/levels/EUR_USD', ohlcv_df)          # or cap['data/levels/EUR_USD'] = df
        cap.mount('data/macro/fred/DGS10', fred_df)
        cap.release_date = '2024-06-01'
        cap['data/levels/EUR_USD']                          # trimmed DataFrame
        cap['data/macro']                                   # trimmed branch (dict)
        sliced = cap.slice('2024-01-15')                    # independent view, shared data

    Non-data objects (API connectors) go in .source_references, never in data.
    """

    def __init__(self, data=None, release_date=None, time_col='time',
                 timezone='America/New_York', _ts_cache=None):
        self._time_col = time_col
        self._tz = timezone
        self._ts_cache = _ts_cache if _ts_cache is not None else {}
        self._rd = None
        self._rd_ns = None
        if isinstance(data, DataCapsule):
            self._tree = data._tree
            self.source_references = data.source_references
            self._tz = data._tz
        else:
            self._tree = {}
            self.source_references = {}
            if data:
                if set(data) != {data_tree.ROOT}:
                    raise DataContractError([(str(k), "all data must be under the 'data' root")
                                             for k in data if k != data_tree.ROOT])
                for path, leaf in data_tree.leaves(data[data_tree.ROOT]):
                    self.mount(path, leaf)
        if release_date is not None:
            self.release_date = release_date

    # ── release_date ─────────────────────────────────────────────────────────

    @property
    def release_date(self):
        return self._rd

    @release_date.setter
    def release_date(self, value):
        ts = self._as_local(value)
        self._rd = ts
        self._rd_ns = None if ts is None else np.datetime64(int(ts.value), 'ns')

    def _as_local(self, value):
        """Any date-like -> tz-naive Timestamp in the capsule's timezone."""
        if value is None:
            return None
        ts = pd.Timestamp(value)
        return ts.tz_convert(self._tz).tz_localize(None) if ts.tzinfo is not None else ts

    # ── writing ──────────────────────────────────────────────────────────────

    def mount(self, path, value):
        """Place a terminal or branch at `path` (under 'data'). Raises DataContractError."""
        try:
            data_tree.mount(self._tree, path, value, time_col=self._time_col)
        except DataContractError as exc:
            _log.error('DataCapsule.mount refused %s: %s', path, exc)
            raise
        self._ts_cache.clear()

    def __setitem__(self, path, value):
        self.mount(path, value)

    def __delitem__(self, path):
        data_tree.unmount(self._tree, path)
        self._ts_cache.clear()

    # ── reading ──────────────────────────────────────────────────────────────

    def walk(self, path):
        """Trimmed terminal or branch at `path` ('data' = the whole tree)."""
        return self._trim(self.raw(path))

    def __getitem__(self, path):
        return self.walk(path)

    def get(self, path, default=None):
        try:
            return self.walk(path)
        except KeyError:
            return default

    def raw(self, path=data_tree.ROOT):
        """Untrimmed terminal or branch at `path`, bypassing release_date."""
        parts = data_tree.split_path(path)
        if isinstance(path, str) and not path.split(data_tree.SEP)[0] == data_tree.ROOT:
            raise KeyError(f"{path!r}: all data lives under 'data/...'")
        return data_tree.walk(self._tree, parts) if parts else self._tree

    def __contains__(self, path):
        try:
            self.raw(path)
            return True
        except (KeyError, DataContractError):
            return False

    def leaves(self, under=data_tree.ROOT):
        """Yield (path, trimmed terminal) for everything at or below `under`."""
        for path, leaf in data_tree.leaves(self._tree, data_tree.split_path(under)):
            yield path, self._trim(leaf)

    def paths(self, under=data_tree.ROOT) -> list:
        return [p for p, _ in data_tree.leaves(self._tree, data_tree.split_path(under))]

    def keys(self):
        return [data_tree.ROOT]

    def __iter__(self):
        return iter(self.keys())

    def __len__(self):
        return len(self.paths())

    def __repr__(self):
        return f"DataCapsule(paths={len(self)}, release_date={self._rd})"

    # ── views ────────────────────────────────────────────────────────────────

    def slice(self, release_date) -> 'DataCapsule':
        """New view at a different release_date; data, cache and references are shared."""
        return DataCapsule(self, release_date=release_date, time_col=self._time_col,
                           timezone=self._tz, _ts_cache=self._ts_cache)

    # ── frequency helpers ────────────────────────────────────────────────────

    def _times(self, obj):
        """tz-naive DatetimeIndex (capsule tz) of a terminal's times, or None."""
        if isinstance(obj, pd.DataFrame) and self._time_col in obj.columns:
            col = pd.to_datetime(obj[self._time_col], errors='coerce')
            return self._localize(pd.DatetimeIndex(col))
        if isinstance(obj.index, pd.DatetimeIndex):
            return self._localize(obj.index)
        return None

    def _localize(self, idx: pd.DatetimeIndex) -> pd.DatetimeIndex:
        return idx.tz_convert(self._tz).tz_localize(None) if idx.tz is not None else idx

    def _median_interval_seconds(self, obj):
        times = self._times(obj)
        if times is None or len(times) < 2:
            return None
        median_td = pd.Series(times).diff().dropna().median()
        return median_td.total_seconds() if not pd.isnull(median_td) else None

    def latest_time(self, min_interval_seconds: float = None, under=LEVELS):
        """Latest time of the highest-frequency terminal under `under` (default the
        trader's levels), ignoring terminals faster than min_interval_seconds."""
        best_ts, min_interval = None, float('inf')
        for _path, obj in data_tree.leaves(self._tree, data_tree.split_path(under)):
            interval = self._median_interval_seconds(obj)
            if interval is None:
                continue
            if min_interval_seconds is not None and interval < min_interval_seconds:
                continue
            if interval < min_interval:
                min_interval = interval
                best_ts = self._times(obj)[-1]
        return best_ts

    def strip_faster_than(self, min_interval_seconds: float, under=LEVELS):
        """Unmount terminals under `under` whose median interval is shorter than given."""
        doomed = [p for p, obj in data_tree.leaves(self._tree, data_tree.split_path(under))
                  if (iv := self._median_interval_seconds(obj)) is not None and iv < min_interval_seconds]
        for path in doomed:
            del self[path]

    def populate(self, instrument_names, data_rate: str = 'M10',
                 sample_size: int = 1000, source_key: str = 'default') -> None:
        """Fetch candles from source_references[source_key] into data/levels/<name>."""
        src = (self.source_references or {}).get(source_key)
        if src is None:
            return
        for name in instrument_names:
            try:
                df = src.get_candle_history(name, data_rate, sample_size)
            except Exception as exc:
                _log.error('populate %s: %s', name, exc)
                continue
            if df is not None and not df.empty:
                self.mount(f'{LEVELS}/{data_tree.safe_segment(name)}', df.reset_index(drop=True))

    # ── internal trim ────────────────────────────────────────────────────────

    def _trim(self, obj):
        if self._rd_ns is None:
            return obj
        if isinstance(obj, (pd.DataFrame, pd.Series)):
            key = id(obj)
            if key not in self._ts_cache:
                times = self._times(obj)
                self._ts_cache[key] = None if times is None else times.to_numpy('datetime64[ns]')
            arr = self._ts_cache[key]
            if arr is None:
                return obj
            out = obj.iloc[:int(np.searchsorted(arr, self._rd_ns, side='right'))]
            if (isinstance(out, pd.DataFrame) and out.shape[1] == 1
                    and isinstance(out.index, pd.DatetimeIndex)):
                return out.iloc[:, 0]          # single-column time-indexed frame reads as a Series
            return out
        if isinstance(obj, dict):
            return {k: self._trim(v) for k, v in obj.items()}
        return obj
