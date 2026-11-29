"""Filesystem anchors for the hub services.

hub_services/ lives in the datahub repo (datahub.arciumsignals.com/datahub/)
and shares the site's database (arcium_hub). hub.settings holds the hub's own
config: optional database_url override, optional site_dir / seed_library_dir
(for hosts where the site isn't in an ancestor folder), and the platform
data-source credentials that connections reference as "hub.settings:<block>".
"""
from __future__ import annotations

import json
import os
import re

HUB_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))   # hub_services/
ROOT = os.path.dirname(HUB_DIR)                                          # datahub/ (import root)
HUB_SETTINGS = os.path.join(HUB_DIR, 'hub.settings')


def _find_up(*parts: str) -> str | None:
    """First <ancestor>/<parts> that exists, walking up from hub_services/."""
    d = ROOT
    while True:
        p = os.path.join(d, *parts)
        if os.path.isdir(p):
            return p
        parent = os.path.dirname(d)
        if parent == d:
            return None
        d = parent


def _settings_dir(key: str) -> str | None:
    try:
        with open(HUB_SETTINGS, encoding='utf-8-sig') as f:
            return (json.load(f) or {}).get(key)
    except (FileNotFoundError, json.JSONDecodeError):
        return None


SITE_DIR = (_settings_dir('site_dir') or os.environ.get('ARCIUM_SITE_DIR')
            or _find_up('arciumsignals') or os.path.join(ROOT, 'arciumsignals'))
CONTROLLER_DIR = (_settings_dir('controller_dir') or _find_up('arcium_controller')
                  or os.path.join(ROOT, 'arcium_controller'))
SEED_LIBRARY_DIR = _settings_dir('seed_library_dir') or os.path.join(CONTROLLER_DIR, 'seed_library')


def setup_sys_path() -> None:
    import sys
    if ROOT not in sys.path:
        sys.path.insert(0, ROOT)


def load_json(path: str, default=None):
    try:
        with open(path, encoding='utf-8-sig') as f:
            return json.load(f)
    except FileNotFoundError:
        return default
    except json.JSONDecodeError as exc:
        raise ValueError(f'invalid JSON in {path}: {exc}') from exc


def hub_settings() -> dict:
    return load_json(HUB_SETTINGS, {}) or {}


def host_name() -> str:
    """Identifies this hub host in process_state rows."""
    return hub_settings().get('host_name') or 'hub'


def database_url() -> str:
    """hub.settings database_url, else the site's DATABASE_URL from .env.local / env."""
    url = hub_settings().get('database_url') or os.environ.get('DATABASE_URL')
    if url:
        return url
    env_file = os.path.join(SITE_DIR, '.env.local')
    try:
        with open(env_file, encoding='utf-8') as f:
            for line in f:
                m = re.match(r'\s*DATABASE_URL\s*=\s*(.+?)\s*$', line)
                if m:
                    return m.group(1).strip().strip('"').strip("'")
    except FileNotFoundError:
        pass
    raise RuntimeError('No database URL: set database_url in hub_services/hub.settings or DATABASE_URL in arciumsignals/.env.local')


def resolve_ref(ref: str, local_settings: dict | None = None) -> dict:
    """Resolve a credentials reference like 'hub.settings:oanda' to that block of
    hub.settings["credentials"]. ('machine.settings:' is accepted as a legacy alias.)
    'none' = a keyless public source."""
    if ref == 'none':
        return {}
    if not ref or ':' not in ref:
        raise ValueError(f'credentials reference must look like "<file>:<block>", got {ref!r}')
    source, block = ref.split(':', 1)
    if source == 'credential':
        # Encrypted credential entered on the site (user or admin).
        from hub_services.common import secrets
        return secrets.credential(block)
    if source not in ('hub.settings', 'machine.settings'):
        raise ValueError(f'unknown credentials source {source!r} in {ref!r}')
    value = (hub_settings().get('credentials') or {}).get(block)
    if not isinstance(value, dict):
        raise ValueError(f'credentials block {block!r} not found in hub.settings')
    return value
