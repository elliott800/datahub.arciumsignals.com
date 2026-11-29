"""Connector-type registry. Any broker/*_source_api.py exposing
register(registry) is discovered automatically — adding a new data source is
one file, no edits here or in the daemon."""
from __future__ import annotations

import importlib
import os
import pkgutil
import sys

from hub_services.source_manager import broker
from hub_services.source_manager.broker.base import SourceConnector

CONNECTOR_REGISTRY: dict[str, type[SourceConnector]] = {}
DISCOVERY_ERRORS: dict[str, str] = {}


def register(connector_type: str, cls: type[SourceConnector]) -> None:
    if not issubclass(cls, SourceConnector):
        raise TypeError(f'{cls!r} must subclass SourceConnector')
    CONNECTOR_REGISTRY[connector_type] = cls


def discover() -> None:
    broker_dir = os.path.dirname(broker.__file__)
    for mod in pkgutil.iter_modules([broker_dir]):
        if not mod.name.endswith('_source_api'):
            continue
        try:
            module = importlib.import_module(f'hub_services.source_manager.broker.{mod.name}')
            hook = getattr(module, 'register', None)
            if callable(hook):
                hook(sys.modules[__name__])
        except Exception as exc:
            DISCOVERY_ERRORS[mod.name] = f'{type(exc).__name__}: {exc}'


def get(connector_type: str) -> type[SourceConnector]:
    if not CONNECTOR_REGISTRY:
        discover()
    try:
        return CONNECTOR_REGISTRY[connector_type]
    except KeyError:
        known = sorted(CONNECTOR_REGISTRY)
        raise KeyError(f'unknown connector type {connector_type!r}; registered: {known}') from None


discover()
