# Vendored from the engine (primary/super_classes/source_api_connector.py) for the hub seed runtime.
from abc import ABC, abstractmethod
import logging
import numbers

import pandas as pd
from functions.timestamp_converter import to_utc_iso8601
from super_classes import data_tree
from super_classes.data_tree import DataContractError

_log = logging.getLogger('arcium.data_contract')


class SourceApiConnector(ABC):
    """
    Abstract base class for market-data API connectors.

    All DataFrames returned by get_candle_history() are guaranteed to have a
    'time' column of tz-naive pd.Timestamp values in self._timezone (default
    America/New_York).  Subclasses implement _get_candle_history(); the base
    class applies _ensure_time_column() before returning.

    self.data is keyed by the UTC ISO 8601 timestamp of the most recently
    released candle (sample.iloc[-1]['time']).  Each key maps to a snapshot
    dict of all data fetched during that update cycle:

        self.data = {
            '2026-05-12T03:03:00': {
                'levels':      pd.DataFrame,
                'book':        pd.DataFrame,
                'price':       {'bid': float, 'ask': float, 'mid': float},
                'margin_rate': float,
                'pips':        float,
            }
        }

    Standard data keys (class-level constants)
    -------------------------------------------
    LEVELS       -> pd.DataFrame  columns: time, open, high, low, close, volume
    BOOK         -> pd.DataFrame  columns: time, type, price, quantity
    PRICE        -> pd.DataFrame  one row:  time, bid, ask, mid
    MARGIN_RATE  -> pd.DataFrame  one row:  time, margin_rate
    PIPS         -> pd.DataFrame  one row:  time, pips

    Data contract (super_classes/data_tree.py): every stored key must end in a
    Series or DataFrame with time. store() converts the standard scalar
    results (a price dict, a float) into one-row frames stamped at the sample
    time, adds a time column to time-less frames, and REFUSES anything else
    (logged to 'arcium.data_contract' and raised as DataContractError). It
    returns the caller's original value, so fetch_price() etc. still return a
    dict / float. data_branch() returns the snapshot ready to mount in a
    DataCapsule.
    """

    LEVELS      = 'levels'
    BOOK        = 'book'
    PRICE       = 'price'
    MARGIN_RATE = 'margin_rate'
    PIPS        = 'pips'

    # Pandas freq strings keyed by broker granularity label
    _FREQ_MAP = {
        'S5': '5s',   'S10': '10s',  'S15': '15s',  'S30': '30s',
        'M1': '1min', 'M2': '2min',  'M4': '4min',  'M5': '5min',
        'M10': '10min', 'M15': '15min', 'M30': '30min',
        'H1': '1h',   'H2': '2h',    'H3': '3h',    'H4': '4h',
        'H6': '6h',   'H8': '8h',    'H12': '12h',
        'D': '1D',    'W': '1W',     'M': 'ME',
    }

    def __init__(self, timezone: str = 'America/New_York'):
        self.data: dict = {}
        self._sample_time: str | None = None
        self._timezone = timezone

    # ------------------------------------------------------------------ #
    #  abstract data-fetch interface                                       #
    # ------------------------------------------------------------------ #

    @abstractmethod
    def _get_candle_history(self, instrument: str, data_rate: str,
                            periods: int) -> pd.DataFrame:
        """
        Fetch raw OHLCV candle history for instrument.
        May or may not include a 'time' column — _ensure_time_column() is
        applied by the concrete get_candle_history() wrapper before returning.
        """

    @abstractmethod
    def fetch_book(self, instrument: str) -> pd.DataFrame:
        """
        Fetch bid/ask order-book depth.
        Must store result via self.store(self.BOOK, df) and return it.
        Expected schema: columns [type, price, quantity]
        """

    @abstractmethod
    def fetch_price(self, instrument: str) -> dict:
        """
        Fetch the current live price.
        Must store result via self.store(self.PRICE, d) and return it.
        Expected return: {'bid': float, 'ask': float, 'mid': float}
        """

    @abstractmethod
    def fetch_margin_rate(self, instrument: str) -> float:
        """
        Fetch the margin rate as a fraction.
        Must store result via self.store(self.MARGIN_RATE, v) and return it.
        """

    @abstractmethod
    def fetch_pips(self, instrument: str) -> float:
        """
        Fetch the pip size for the instrument.
        Must store result via self.store(self.PIPS, v) and return it.
        """

    @abstractmethod
    def convert_currency(self, from_currency: str, to_currency: str,
                         amount: float = 1.0) -> float:
        """
        Convert amount between currencies using live pricing.
        Not stored in self.data.
        """

    # ------------------------------------------------------------------ #
    #  concrete candle-history interface                                   #
    # ------------------------------------------------------------------ #

    def get_candle_history(self, instrument: str, data_rate: str = 'M1',
                           periods: int = 5000) -> pd.DataFrame:
        """
        Fetch OHLCV history and guarantee a tz-naive 'time' column in
        self._timezone.  Calls _get_candle_history() then _ensure_time_column().
        """
        df = self._get_candle_history(instrument, data_rate, periods)
        return self._ensure_time_column(df, data_rate)

    def fetch_levels(self, instrument: str, data_rate: str,
                     periods: int) -> pd.DataFrame:
        """
        Fetch OHLCV history and store it as LEVELS.  Calls get_candle_history()
        (which guarantees the 'time' column) then self.store().
        """
        df = self.get_candle_history(instrument, data_rate, periods)
        return self.store(self.LEVELS, df)

    # ------------------------------------------------------------------ #
    #  time-column guarantee                                               #
    # ------------------------------------------------------------------ #

    def _ensure_time_column(self, df: pd.DataFrame, data_rate: str) -> pd.DataFrame:
        """
        Guarantee a tz-naive 'time' column whose values are in self._timezone.

        - If 'time' is absent: synthetic timestamps are generated ending now,
          spaced by the freq implied by data_rate.
        - If 'time' is present as UTC strings (e.g. OANDA ISO format): parsed
          as UTC-aware, converted to self._timezone, then tzinfo stripped.
        - If 'time' is already a datetime dtype: assumed correct, left as-is.
        """
        df = df.copy()
        if 'time' not in df.columns:
            # Bars without real timestamps are not market data (e.g. a connector's
            # synthetic fallback after a failed fetch) — refuse rather than invent times.
            raise DataContractError([(data_tree.join_path(('levels',)),
                                      'source returned bars without timestamps (refusing synthetic data)')])
        else:
            col = df['time']
            # pandas 3 stores text as dtype 'str', not object — check for any string dtype
            if col.dtype == object or pd.api.types.is_string_dtype(col):
                # String timestamps — parse as UTC then convert to local tz
                parsed = pd.to_datetime(col, utc=True, errors='coerce')
                df['time'] = parsed.dt.tz_convert(self._timezone).dt.tz_localize(None)
            # datetime dtype already in place — leave values unchanged
        df.index = range(len(df))
        return df

    # ------------------------------------------------------------------ #
    #  timestamp normalisation                                             #
    # ------------------------------------------------------------------ #

    @staticmethod
    def _normalize_ts(value):
        """Convert a single timestamp value to a UTC ISO 8601 string."""
        if isinstance(value, str):
            try:
                return to_utc_iso8601(value)
            except Exception:
                return value
        try:
            return to_utc_iso8601(value.isoformat())
        except Exception:
            return value

    def _normalize_timestamps(self, value):
        """
        Normalize 'time' column in a DataFrame.

        String-valued 'time' columns are converted to UTC ISO 8601 strings.
        Datetime-valued columns (already processed by _ensure_time_column)
        are left untouched — converting them again would corrupt the timezone.
        """
        if isinstance(value, pd.DataFrame) and 'time' in value.columns:
            if value['time'].dtype == object or pd.api.types.is_string_dtype(value['time']):
                value = value.copy()
                value['time'] = value['time'].apply(self._normalize_ts)
        elif isinstance(value, dict) and 'time' in value:
            if isinstance(value['time'], str):
                value = dict(value)
                value['time'] = self._normalize_ts(value['time'])
        return value

    def _extract_sample_time(self, value) -> str | None:
        """
        Return a string key for the snapshot from the last row of a levels
        DataFrame.  Handles both string and datetime 'time' values.
        """
        if (isinstance(value, pd.DataFrame)
                and 'time' in value.columns
                and not value.empty):
            ts = value.iloc[-1]['time']
            if isinstance(ts, str):
                return ts
            try:
                return pd.Timestamp(ts).isoformat()
            except Exception:
                pass
        return None

    # ------------------------------------------------------------------ #
    #  storage                                                             #
    # ------------------------------------------------------------------ #

    def store(self, key: str, value) -> object:
        """
        Normalize timestamps, then store value in self.data[sample_time][key].

        If value is a levels DataFrame its last row's 'time' becomes the
        snapshot key.  All subsequent stores in the same update cycle share
        that key.  When a new candle timestamp arrives the previous snapshot
        is evicted so self.data never accumulates stale entries.
        """
        original = value
        value = self._normalize_timestamps(value)

        if key == self.LEVELS:
            ts = self._extract_sample_time(value)
            if ts is not None and ts != self._sample_time:
                if self._sample_time in self.data:
                    del self.data[self._sample_time]
                self._sample_time = ts

        terminal = self._as_terminal(key, value)
        snapshot_key = self._sample_time if self._sample_time else 'default'
        if snapshot_key not in self.data:
            self.data[snapshot_key] = {}
        self.data[snapshot_key][key] = terminal
        return original

    def _stamp(self) -> pd.Timestamp:
        """Time for one-row snapshot frames: the current sample time, else now."""
        if self._sample_time:
            try:
                ts = pd.Timestamp(self._sample_time)
                return ts.tz_convert(self._timezone).tz_localize(None) if ts.tzinfo else ts
            except Exception:
                pass
        return pd.Timestamp.now(tz=self._timezone).tz_localize(None).floor('s')

    def _as_terminal(self, key: str, value):
        """Express `value` as a contract terminal (Series/DataFrame with time) or refuse."""
        path = data_tree.join_path((data_tree.safe_segment(key),))
        if key != data_tree.safe_segment(key):
            raise self._refuse(path, f'data key {key!r} is not a valid path segment')
        if isinstance(value, pd.DataFrame):
            if 'time' not in value.columns and not isinstance(value.index, pd.DatetimeIndex):
                value = value.copy()
                value.insert(0, 'time', self._stamp())
            out = value
        elif isinstance(value, pd.Series):
            out = value if isinstance(value.index, pd.DatetimeIndex) else                 pd.DataFrame([value.to_dict()]).assign(time=self._stamp())
        elif isinstance(value, dict) and value and all(
                isinstance(v, numbers.Number) or v is None or isinstance(v, str) for v in value.values()):
            row = {k: v for k, v in value.items() if k != 'time'}
            out = pd.DataFrame([{'time': self._stamp(), **row}])
        elif isinstance(value, numbers.Number) and not isinstance(value, bool):
            out = pd.DataFrame([{'time': self._stamp(), key: float(value)}])
        else:
            raise self._refuse(path, f'ends in {type(value).__name__} — a source key must end in a '
                                     f'Series, DataFrame or collection of DataFrames')
        problems = data_tree.violations(out, (data_tree.safe_segment(key),))
        if problems:
            raise self._refuse(*problems[0])
        return out

    def _refuse(self, path: str, problem: str) -> DataContractError:
        _log.error('%s refused %s: %s', type(self).__name__, path, problem)
        return DataContractError([(path, problem)])

    def data_branch(self) -> dict:
        """The latest snapshot as a data branch {key: terminal}, ready for
        DataCapsule.mount('data/<somewhere>', api.data_branch())."""
        return dict(self.data.get(self._sample_time or 'default', {}))

    def fetch(self, key: str, fetcher, *args, **kwargs):
        """
        Call fetcher(*args, **kwargs) and store the result via store().
        Use for ad-hoc data keys that don't map to a standard abstract method.
        """
        return self.store(key, fetcher(*args, **kwargs))

    def get(self, key: str, default=None):
        """Retrieve a value from the latest snapshot by its data key."""
        snapshot = self.data.get(self._sample_time or 'default', {})
        return snapshot.get(key, default)

    # ------------------------------------------------------------------ #
    #  update cycle                                                        #
    # ------------------------------------------------------------------ #

    def update(self, instrument: str, data_rate: str = 'M1', periods: int = 5000) -> None:
        """
        Standard per-instrument update cycle.
        fetch_levels must be called first so the snapshot timestamp is set
        before book, price, and other per-cycle data are stored.
        """
        self.fetch_levels(instrument, data_rate, periods)
        self.fetch_book(instrument)

    # ------------------------------------------------------------------ #
    #  introspection                                                       #
    # ------------------------------------------------------------------ #

    @property
    def sample_time(self) -> str | None:
        """Timestamp string of the most recently stored candle."""
        return self._sample_time

    @property
    def available_keys(self) -> list:
        """Data keys present in the current snapshot."""
        return list(self.data.get(self._sample_time or 'default', {}).keys())

    def __repr__(self) -> str:
        return (
            f"{self.__class__.__name__}("
            f"sample_time={self._sample_time!r}, "
            f"data_keys={self.available_keys})"
        )
