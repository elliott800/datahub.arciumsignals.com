"""
arcium_hub contracts: source manifests, unique instrument references,
portfolio rules and spread-instrument order splitting.

Nothing here talks to a broker or a feed. It defines what must be true before
a source is trusted, how every feed is addressed, and how an order on a
synthetic instrument is split. Credentials are never stored: only a
`credential_ref` (the name of the secret in the vault) is logged.
"""
from __future__ import annotations

import re
from dataclasses import dataclass, field
from datetime import datetime, timezone

import pandas as pd

ROOT = 'data'

# Domains a source may write. 'engine' is hub-computed and never source-written.
DOMAINS = ('levels', 'book', 'derivs', 'spreads', 'macro', 'fundamental',
           'social', 'text', 'weather', 'exhaust', 'signals')

# What the capsule's trimming time (the time column) must mean per domain.
AVAILABLE_AT_RULES = {
    'levels':      'bar close time (open + interval), not open time',
    'book':        'snapshot capture time',
    'derivs':      'quote time',
    'spreads':     'latest available_at among the legs',
    'macro':       'release time; revisions are new vintage rows',
    'fundamental': 'filing or acceptance time; restatements are new rows',
    'social':      'post time plus ingest delay; edits and deletes are new rows',
    'text':        'publication time plus ingest delay',
    'weather':     'forecast issue time, not the valid time',
    'exhaust':     'time the hub first collected the value',
    'signals':     'time the signal was computed',
}

SPREAD_BASES = ('units',)  # 'notional' and 'vol' need price conversion; not implemented

_KEY_RE = re.compile(r'^[a-z][a-z0-9_]*$')
_PART_RE = re.compile(r'^[a-z][a-z0-9]*(?:_[a-z0-9]+)*$')   # no double underscore: '__' separates owner from name


def user_key(owner_id: str, name: str) -> str:
    """Every source_key and broker_key is namespaced by its owner: 'owner__name'."""
    for label, part in (('owner_id', owner_id), ('name', name)):
        if not _PART_RE.match(part or ''):
            raise ValueError(f"{label} {part!r}: lowercase letters, digits, single underscores only")
    return f"{owner_id}__{name}"


def owner_of(key: str) -> str:
    return key.split('__', 1)[0]


class ConformityError(Exception):
    def __init__(self, problems):
        self.problems = list(problems)
        super().__init__('; '.join(self.problems))


def safe_segment(name: str) -> str:
    # '@' is kept so X handles stay distinct ('@fed' vs '_fed'). In production,
    # swap in super_classes.data_tree.safe_segment so paths match the capsule.
    return re.sub(r'[^A-Za-z0-9_.@\-]', '_', str(name))


# ── source manifests and conformity ─────────────────────────────────────────

@dataclass(frozen=True)
class SourceManifest:
    """The lookup map a source submits. The source keeps its own structure."""
    source_key: str
    domain: str
    id_pattern: str = r'.+'          # which native ids this source serves
    time_col: str = 'time'           # the column the capsule trims on = available_at
    event_col: str | None = None     # when the thing happened (period end, valid time)
    available_at_rule: str = ''      # must say what time_col means
    timezone: str = 'America/New_York'
    frequency: str | None = None

    def problems(self):
        out = []
        if not _KEY_RE.match(self.source_key or ''):
            out.append(f"source_key {self.source_key!r} must be lowercase letters, digits, underscores")
        if self.domain not in DOMAINS:
            out.append(f"domain {self.domain!r} not one of {DOMAINS}")
        if not self.available_at_rule.strip():
            out.append("available_at_rule is required: say what time_col means for this source")
        try:
            re.compile(self.id_pattern)
        except re.error as exc:
            out.append(f"id_pattern does not compile: {exc}")
        return out


def check_frame(manifest: SourceManifest, native_id: str, frame) -> None:
    """Raise ConformityError unless `frame` satisfies the capsule contract."""
    problems = list(manifest.problems())
    if not re.fullmatch(manifest.id_pattern, str(native_id)):
        problems.append(f"native id {native_id!r} does not match id_pattern")
    if not isinstance(frame, (pd.DataFrame, pd.Series)):
        problems.append("terminal must be a Series or DataFrame")
        raise ConformityError(problems)

    times = None
    if isinstance(frame, pd.DataFrame) and manifest.time_col in frame.columns:
        times = pd.to_datetime(frame[manifest.time_col], errors='coerce')
    elif isinstance(frame.index, pd.DatetimeIndex):
        times = pd.Series(frame.index)
    if times is None:
        problems.append(f"no time: need column {manifest.time_col!r} or a DatetimeIndex")
    else:
        if times.isna().any():
            problems.append("time contains unparseable or null values")
        elif not times.is_monotonic_increasing:
            problems.append("time must be sorted ascending (capsule trims by binary search)")
        if manifest.event_col and isinstance(frame, pd.DataFrame) and manifest.event_col in frame.columns:
            events = pd.to_datetime(frame[manifest.event_col], errors='coerce')
            try:
                if (events.values > times.values).any():
                    problems.append(f"{manifest.event_col} is later than {manifest.time_col}: look-ahead")
            except TypeError:
                problems.append("event and time columns mix tz-aware and naive values")
    if problems:
        raise ConformityError(problems)


def bar_close_times(open_times, interval_seconds: float) -> pd.Series:
    """Oanda candle `time` is the bar OPEN. The capsule must trim on the close."""
    return pd.to_datetime(pd.Series(open_times)) + pd.Timedelta(seconds=float(interval_seconds))


# ── unique references ───────────────────────────────────────────────────────

@dataclass(frozen=True)
class InstrumentRef:
    """
    One tradable thing on one broker, priced by one source.
    The same instrument on two brokers is two refs (distinct `key`) that share
    `instrument`, so venues can be compared and arbitraged.
    """
    instrument: str
    broker_key: str
    source_key: str

    def __post_init__(self):
        object.__setattr__(self, 'instrument', str(self.instrument).upper().replace('-', '_').strip())
        for field_name in ('instrument', 'broker_key', 'source_key'):
            if not getattr(self, field_name):
                raise ValueError(f"{field_name} is required")

    @property
    def key(self) -> str:
        return f"{self.broker_key}:{self.instrument}"

    @property
    def data_key(self) -> str:
        """The 1-minute base series. Lower rates are derived from it."""
        return self.data_key_for('M1')

    def data_key_for(self, rate: str = 'M1') -> str:
        return f"levels:{self.source_key}/{self.instrument}.{rate}"


def resolve(key: str) -> str:
    """'macro:fred/DGS10' -> 'data/macro/fred/DGS10'."""
    try:
        domain, rest = key.split(':', 1)
        source_key, native_id = rest.split('/', 1)
    except ValueError:
        raise KeyError(f"{key!r}: expected 'domain:source_key/native_id'") from None
    if domain not in DOMAINS:
        raise KeyError(f"{key!r}: unknown domain {domain!r}")
    return f"{ROOT}/{domain}/{source_key}/{safe_segment(native_id)}"


# ── registry ────────────────────────────────────────────────────────────────

@dataclass
class Registry:
    sources: dict = field(default_factory=dict)      # source_key -> manifest
    source_meta: dict = field(default_factory=dict)  # source_key -> {'owner_id', 'visibility'}
    brokers: dict = field(default_factory=dict)      # broker_key -> {'owner_id', 'credential_ref'}
    credential_log: list = field(default_factory=list)

    def _require_owned_key(self, key: str, owner_id: str):
        if not _PART_RE.match(owner_id or ''):
            raise ConformityError([f"owner_id {owner_id!r} is not valid"])
        if not key.startswith(f"{owner_id}__") or not _PART_RE.match(key[len(owner_id) + 2:]):
            raise ConformityError([f"key {key!r} must be '{owner_id}__<name>' (use user_key)"])

    def register_source(self, manifest: SourceManifest, samples: dict, credential_ref: str,
                        owner_id: str, visibility: str) -> str:
        """Conformity-check sample frames, log the credential reference, issue the key.
        `visibility` is required: 'public' (any user may add it) or 'personal' (owner only)."""
        if visibility not in ('public', 'personal'):
            raise ConformityError(["visibility must be 'public' or 'personal'"])
        self._require_owned_key(manifest.source_key, owner_id)
        if manifest.source_key in self.sources:
            raise ConformityError([f"source_key {manifest.source_key!r} already registered"])
        if not samples:
            raise ConformityError(["at least one sample frame is required"])
        problems = []
        for native_id, frame in samples.items():
            try:
                check_frame(manifest, native_id, frame)
            except ConformityError as exc:
                problems += [f"{native_id}: {p}" for p in exc.problems]
        if problems:
            raise ConformityError(problems)
        self._log('source', manifest.source_key, credential_ref, owner_id)
        self.sources[manifest.source_key] = manifest
        self.source_meta[manifest.source_key] = {'owner_id': owner_id, 'visibility': visibility}
        return manifest.source_key

    def register_broker(self, broker_key: str, owner_id: str, credential_ref: str) -> str:
        """Broker accounts are always personal: only their owner can trade through them."""
        self._require_owned_key(broker_key, owner_id)
        if broker_key in self.brokers:
            raise ConformityError([f"broker_key {broker_key!r} already registered"])
        self._log('broker', broker_key, credential_ref, owner_id)
        self.brokers[broker_key] = {'owner_id': owner_id, 'credential_ref': credential_ref}
        return broker_key

    def _log(self, kind, key, credential_ref, owner_id):
        self.credential_log.append({'kind': kind, 'key': key, 'owner_id': owner_id,
                                    'credential_ref': credential_ref,
                                    'at': datetime.now(timezone.utc).isoformat()})


# ── portfolio ───────────────────────────────────────────────────────────────

def _round_half_away(x: float) -> int:
    return int(abs(x) + 0.5) * (1 if x >= 0 else -1)


@dataclass(frozen=True)
class SplitPlan:
    spread: str
    orders: tuple        # ((InstrumentRef, signed_units), ...)
    residuals: dict      # ref.key -> raw minus rounded units


@dataclass(frozen=True)
class SpreadDefinition:
    name: str
    legs: tuple          # ((InstrumentRef, signed_weight), ...)
    basis: str = 'units'

    def __post_init__(self):
        if self.basis not in SPREAD_BASES:
            raise ValueError(f"basis {self.basis!r} not implemented; use one of {SPREAD_BASES}")
        if len(self.legs) < 2:
            raise ValueError("a spread needs at least two legs")
        if any(w == 0 for _, w in self.legs):
            raise ValueError("leg weights must be non-zero")
        if len({r.key for r, _ in self.legs}) != len(self.legs):
            raise ValueError("each leg must be a distinct broker:instrument")

    def split_order(self, units: float, min_sizes: dict | None = None) -> SplitPlan:
        """Buy (+) or sell (-) `units` of the spread: each leg gets units * weight."""
        min_sizes = min_sizes or {}
        orders, residuals = [], {}
        for ref, weight in self.legs:
            raw = units * weight
            q = _round_half_away(raw)
            if abs(q) < min_sizes.get(ref.key, 1):
                q = 0
            residuals[ref.key] = raw - q
            if q:
                orders.append((ref, q))
        if not orders:
            raise ValueError("order rounds to zero on every leg")
        return SplitPlan(self.name, tuple(orders), residuals)


def unwind_orders(plan: SplitPlan, filled_keys) -> list:
    """Opposite orders for legs that filled when another leg failed."""
    filled = set(filled_keys)
    return [(ref, -q) for ref, q in plan.orders if ref.key in filled]


class Portfolio:
    """Adding an instrument needs a registered broker AND a registered source."""

    def __init__(self, registry: Registry, owner_id: str):
        self.registry = registry
        self.owner_id = owner_id
        self.lines: dict = {}
        self.spreads: dict = {}

    def add(self, instrument: str, broker_key: str | None, source_key: str | None) -> InstrumentRef:
        if not broker_key:
            raise ValueError("broker specification is required")
        if not source_key:
            raise ValueError("source specification is required")
        broker = self.registry.brokers.get(broker_key)
        if broker is None:
            raise ValueError(f"broker {broker_key!r} is not registered")
        if broker['owner_id'] != self.owner_id:
            raise PermissionError(f"broker {broker_key!r} belongs to another user")
        source = self.registry.sources.get(source_key)
        if source is None:
            raise ValueError(f"source {source_key!r} is not registered")
        meta = self.registry.source_meta[source_key]
        if meta['visibility'] != 'public' and meta['owner_id'] != self.owner_id:
            raise PermissionError(f"source {source_key!r} is personal to another user")
        if source.domain != 'levels':
            raise ValueError(f"source {source_key!r} serves {source.domain!r}, not instrument levels")
        ref = InstrumentRef(instrument, broker_key, source_key)
        if ref.key in self.lines:
            raise ValueError(f"{ref.key} is already in the portfolio")
        self.lines[ref.key] = ref
        return ref

    def venues(self, instrument: str) -> list:
        """Every broker line for one instrument: the arbitrage set."""
        inst = str(instrument).upper().replace('-', '_')
        return [r for r in self.lines.values() if r.instrument == inst]

    def add_spread(self, name: str, legs) -> SpreadDefinition:
        resolved = []
        for key, weight in legs:
            if key not in self.lines:
                raise ValueError(f"leg {key!r} must be added to the portfolio first")
            resolved.append((self.lines[key], weight))
        spread = SpreadDefinition(name, tuple(resolved))
        self.spreads[name] = spread
        return spread
