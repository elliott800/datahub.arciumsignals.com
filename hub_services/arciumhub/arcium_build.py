#!/usr/bin/env python3
"""
arcium_build.py: one-command setup for arcium_hub on your home machine.

    python arcium_build.py                 # scaffold, venv, install, preflight, tests
    python arcium_build.py --skip-install  # no venv / pip (offline), use this Python
    python arcium_build.py --skip-tests
    python arcium_build.py --home D:\\arcium_hub

Run it from the folder that holds data_capsule.py, oanda_source_api.py,
oanda_broker_api.py and hub_contracts.py. It never overwrites an existing file
and never moves your code. Secrets are never written by this script.
"""
from __future__ import annotations

import argparse
import importlib.util
import os
import stat
import subprocess
import sys
import venv
from pathlib import Path

MIN_PYTHON = (3, 10)

REQUIREMENTS = """\
pandas>=2.2
numpy>=1.26
requests>=2.31
oandapyV20>=0.7.2
pytest>=8.0
"""

PACKAGES = ['super_classes', 'functions', 'hub']          # get __init__.py
DIRS = ['config/clients', 'config/sources', 'logs', 'tests']

YOUR_FILES = ['data_capsule.py', 'oanda_source_api.py', 'oanda_broker_api.py', 'hub_contracts.py', 'hub_submission.py', 'hub_collector.py']

# Modules your code imports that this script does not supply.
YOUR_MODULES = [
    ('super_classes.data_tree', 'imported by data_capsule.py'),
    ('super_classes.source_api_connector', 'imported by oanda_source_api.py'),
    ('super_classes.broker_api_connector', 'imported by oanda_broker_api.py'),
    ('functions.functions', 'resample_ohlcv, derived_rates for oanda_source_api.py'),
]

CLIENT_TEMPLATE = """\
# One file per client. Copy to <client_id>.toml and fill in.
# This file holds live credentials: keep it local, never commit it.
client_id   = "client_a"
broker_key  = "oanda_client_a"     # unique per client account; lowercase, digits, underscores
environment = "practice"           # practice or live
account_id  = ""                   # the client's own OANDA account number
api_token   = ""                   # the client's own OANDA API key
credential_ref = "vault/client_a"  # the name logged in the credential log, never the secret
"""

SOURCE_TEMPLATE = """\
# One file per data source. Submitted for the conformity check at registration.
source_key  = "oanda_prod"
domain      = "levels"             # levels, book, derivs, macro, fundamental, social, text, weather, exhaust, signals
id_pattern  = '[A-Z]{3}_[A-Z]{3}(\\.[A-Z0-9]+)?'
time_col    = "time"               # this column is what the capsule trims on
event_col   = ""                   # optional: when it happened (period end, valid time)
available_at_rule = "bar close time (open + interval)"
timezone    = "America/New_York"
credential_ref = "vault/oanda_prod"

[collection]
interval_seconds  = 60             # base collection rate; lower rates are built from 1-minute bars
fast_lookback     = 3              # minutes fetched on every normal pass
default_lookback  = 1000           # minutes fetched when a missed minute is detected
max_lookback      = 5000           # the source's per-request cap
derived_rates     = ["M5", "M15", "H1", "H4"]
late_tolerance_bars = 1
timezone          = "America/New_York"

# First matching rule wins; tune to the market's open and close.
[[collection.lookback_rules]]
weekdays = [6]                     # Sunday (0 = Monday)
start_hour = 17
end_hour = 24
minutes = 3500

[[collection.lookback_rules]]
weekdays = [0]                     # Monday
start_hour = 0
end_hour = 24
minutes = 4000
"""

GITIGNORE = """\
.venv/
__pycache__/
logs/
config/clients/*.toml
!config/clients/example_client.toml
"""


def say(msg=''):
    print(msg, flush=True)


def write_new(path: Path, text: str) -> bool:
    if path.exists():
        return False
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding='utf-8')
    return True


def scaffold(home: Path):
    say('1. Scaffold')
    for d in DIRS:
        (home / d).mkdir(parents=True, exist_ok=True)
    for pkg in PACKAGES:
        (home / pkg).mkdir(exist_ok=True)
        write_new(home / pkg / '__init__.py', '')
    created = [write_new(home / 'requirements.txt', REQUIREMENTS),
               write_new(home / '.gitignore', GITIGNORE),
               write_new(home / 'config/clients/example_client.toml', CLIENT_TEMPLATE),
               write_new(home / 'config/sources/example_source.toml', SOURCE_TEMPLATE)]
    say(f"   folders ready; {sum(created)} new template file(s), existing files left alone")
    if os.name != 'nt':
        for f in (home / 'config/clients').glob('*.toml'):
            f.chmod(stat.S_IRUSR | stat.S_IWUSR)     # owner-only: these hold API keys
        say('   client settings files set to owner-only (600)')


def make_env(home: Path, skip_install: bool) -> str:
    say('2. Environment')
    if skip_install:
        say(f"   skipped (using {sys.executable})")
        return sys.executable
    env_dir = home / '.venv'
    if not env_dir.exists():
        venv.create(env_dir, with_pip=True)
    py = env_dir / ('Scripts/python.exe' if os.name == 'nt' else 'bin/python')
    subprocess.run([str(py), '-m', 'pip', 'install', '-q', '-r', str(home / 'requirements.txt')], check=True)
    say(f"   {py} ready, requirements installed")
    return str(py)


def preflight(home: Path) -> bool:
    say('3. Preflight')
    ok = True
    for name in YOUR_FILES:
        present = (home / name).exists()
        ok &= present
        say(f"   [{'ok' if present else 'MISSING'}] {name}")
    sys.path.insert(0, str(home))
    for mod, why in YOUR_MODULES:
        try:
            found = importlib.util.find_spec(mod) is not None
        except (ImportError, ValueError):
            found = False
        ok &= found
        say(f"   [{'ok' if found else 'MISSING'}] {mod}  ({why})")
    for name in ('oanda_source_api.py', 'oanda_broker_api.py'):
        path = home / name
        if path.exists() and "'verify': False" in path.read_text(encoding='utf-8', errors='replace'):
            say(f"   [WARN] {name} turns TLS verification off (verify=False)")
    return ok


def run_tests(home: Path, py: str) -> bool:
    say('4. Tests')
    if not list(home.glob('test_*.py')) and not list((home / 'tests').glob('test_*.py')):
        say('   no tests found')
        return True
    result = subprocess.run([py, '-m', 'pytest', '-q'], cwd=home)
    return result.returncode == 0


def main() -> int:
    ap = argparse.ArgumentParser(description='Build arcium_hub on this machine')
    ap.add_argument('--home', default=str(Path(__file__).resolve().parent))
    ap.add_argument('--skip-install', action='store_true')
    ap.add_argument('--skip-tests', action='store_true')
    args = ap.parse_args()

    if sys.version_info < MIN_PYTHON:
        say(f"Python {MIN_PYTHON[0]}.{MIN_PYTHON[1]}+ required; this is {sys.version.split()[0]}")
        return 1
    home = Path(args.home).resolve()
    say(f"arcium_hub build in {home}\n")
    scaffold(home)
    py = make_env(home, args.skip_install)
    ready = preflight(home)
    tests_ok = True if args.skip_tests else run_tests(home, py)
    say('\nSummary')
    say(f"   files and modules: {'complete' if ready else 'incomplete, see MISSING above'}")
    say(f"   tests: {'skipped' if args.skip_tests else ('pass' if tests_ok else 'FAIL')}")
    say('   next: fill config/clients/<client>.toml, then register sources and brokers')
    return 0 if ready and tests_ok else 1


if __name__ == '__main__':
    sys.exit(main())
