"""Seed bundles: canonicalize, validate, and zip deterministically.

Canonical shape (what the engine actually reads/imports):
  seed.header
  settings/trader.settings, settings/optimizer.settings
  package/{alpha_models,indicators,features,event_samplers}/
  package/primary/{broker_apis,source_apis}/

Accepted input variants are normalized into that shape:
  - flat package/{broker_apis,source_apis}  -> package/primary/...
  - flat trader.settings / optimizer.settings at the root -> settings/
Never bundled: __pycache__, *.pyc/*.pyo, seed.db, settings/database.settings
(machine-local, written per stack at plant time), and credential values in
settings files (api_key, account_id, tokens, secrets, passwords) — those are
blanked here and filled from the planting machine's controller/machine.settings
by select_seed.py, so seeds can be shared/synced without carrying secrets.

Zips are deterministic (sorted entries, fixed timestamps) so identical
content always hashes identically — re-scanning never invents versions.
"""
from __future__ import annotations

import filecmp
import hashlib
import io
import json
import os
import shutil
import stat
import tempfile
import zipfile
from dataclasses import dataclass, field


def _clear_readonly(func, path, _exc) -> None:
    os.chmod(path, stat.S_IWRITE | stat.S_IREAD | stat.S_IEXEC)
    func(path)


def rmtree(path: str) -> None:
    """shutil.rmtree that also removes read-only files/dirs (common on this
    machine's seed folders, and copied along by copytree)."""
    shutil.rmtree(path, onexc=_clear_readonly)


def make_writable(path: str) -> None:
    for root, dirs, files in os.walk(path):
        for name in dirs + files:
            p = os.path.join(root, name)
            os.chmod(p, os.stat(p).st_mode | stat.S_IWRITE)
    os.chmod(path, os.stat(path).st_mode | stat.S_IWRITE)

PACKAGE_DIRS = ('alpha_models', 'indicators', 'features', 'event_samplers')
PRIMARY_DIRS = ('broker_apis', 'source_apis')
SETTINGS_FILES = ('trader.settings', 'optimizer.settings')
_EXCLUDE_FILES = {'seed.db'}
_ZIP_DATE = (1980, 1, 1, 0, 0, 0)
SECRET_KEYS = {'api_key', 'api_token', 'access_token', 'account_id', 'password', 'secret', 'token'}


class BundleError(Exception):
    pass


@dataclass
class Bundle:
    data: bytes
    bundle_hash: str
    header: dict
    files: list[str] = field(default_factory=list)

    @property
    def size(self) -> int:
        return len(self.data)


def sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def read_header(seed_dir: str) -> dict:
    path = os.path.join(seed_dir, 'seed.header')
    try:
        with open(path, encoding='utf-8-sig') as f:
            data = json.load(f)
    except FileNotFoundError:
        raise BundleError('missing seed.header') from None
    except json.JSONDecodeError as exc:
        raise BundleError(f'seed.header is not valid JSON: {exc}') from None
    if not isinstance(data, dict):
        raise BundleError('seed.header must be a JSON object')
    return data


def _ignore(dirpath: str, names: list[str]) -> list[str]:
    return [n for n in names
            if n == '__pycache__' or n.endswith(('.pyc', '.pyo')) or n in _EXCLUDE_FILES]


def _move_into(src: str, dst: str, label: str) -> None:
    """Move src -> dst; if dst exists it must hold identical content."""
    if not os.path.exists(src):
        return
    if os.path.exists(dst):
        cmp = filecmp.dircmp(src, dst) if os.path.isdir(src) else None
        same = (filecmp.cmp(src, dst, shallow=False) if cmp is None
                else not (cmp.left_only or cmp.diff_files or cmp.funny_files or _subdirs_differ(cmp)))
        if not same:
            raise BundleError(f'{label}: both flat and nested copies exist and differ')
        rmtree(src) if os.path.isdir(src) else os.remove(src)
        return
    os.makedirs(os.path.dirname(dst), exist_ok=True)
    shutil.move(src, dst)


def _subdirs_differ(cmp: filecmp.dircmp) -> bool:
    return any(sub.left_only or sub.diff_files or sub.funny_files or _subdirs_differ(sub)
               for sub in cmp.subdirs.values())


def _blank_secrets(obj) -> bool:
    changed = False
    if isinstance(obj, dict):
        for k, v in obj.items():
            if k.lower() in SECRET_KEYS and isinstance(v, str) and v:
                obj[k] = ''
                changed = True
            else:
                changed |= _blank_secrets(v)
    elif isinstance(obj, list):
        for v in obj:
            changed |= _blank_secrets(v)
    return changed


def strip_secrets(settings_dir: str) -> list[str]:
    stripped = []
    for fname in SETTINGS_FILES:
        path = os.path.join(settings_dir, fname)
        if not os.path.isfile(path):
            continue
        with open(path, encoding='utf-8-sig') as f:
            data = json.load(f)
        if _blank_secrets(data):
            with open(path, 'w', encoding='utf-8') as f:
                json.dump(data, f, indent=4)
            stripped.append(fname)
    return stripped


def canonicalize(seed_dir: str, work_dir: str) -> str:
    """Copy seed_dir into work_dir in canonical shape and validate it.
    The source folder is never modified. Returns the canonical directory."""
    if not os.path.isdir(seed_dir):
        raise BundleError(f'not a directory: {seed_dir}')
    out = os.path.join(work_dir, 'seed')
    shutil.copytree(seed_dir, out, ignore=_ignore)
    make_writable(out)
    db_settings = os.path.join(out, 'settings', 'database.settings')
    if os.path.exists(db_settings):
        os.remove(db_settings)

    pkg = os.path.join(out, 'package')
    for kind in PRIMARY_DIRS:
        _move_into(os.path.join(pkg, kind), os.path.join(pkg, 'primary', kind), f'package/{kind}')
    for fname in SETTINGS_FILES:
        _move_into(os.path.join(out, fname), os.path.join(out, 'settings', fname), fname)
    try:
        strip_secrets(os.path.join(out, 'settings'))
    except json.JSONDecodeError as exc:
        raise BundleError(f'settings file is not valid JSON: {exc}') from None

    problems = []
    read_header(out)
    for fname in SETTINGS_FILES:
        if not os.path.isfile(os.path.join(out, 'settings', fname)):
            problems.append(f'missing settings/{fname}')
    for kind in PACKAGE_DIRS:
        if not os.path.isdir(os.path.join(pkg, kind)):
            problems.append(f'missing package/{kind}/')
    for kind in PRIMARY_DIRS:
        if not os.path.isdir(os.path.join(pkg, 'primary', kind)):
            problems.append(f'missing package/primary/{kind}/')
    if problems:
        raise BundleError('; '.join(problems))
    return out


def zip_dir(src: str) -> tuple[bytes, list[str]]:
    entries = []
    for root, dirs, files in os.walk(src):
        dirs[:] = sorted(d for d in dirs if d != '__pycache__')
        for fname in files:
            if fname.endswith(('.pyc', '.pyo')):
                continue
            abs_path = os.path.join(root, fname)
            entries.append((os.path.relpath(abs_path, src).replace(os.sep, '/'), abs_path))
    entries.sort()
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, 'w', zipfile.ZIP_DEFLATED) as zf:
        for rel, abs_path in entries:
            info = zipfile.ZipInfo(rel, date_time=_ZIP_DATE)
            info.compress_type = zipfile.ZIP_DEFLATED
            info.external_attr = 0o644 << 16
            with open(abs_path, 'rb') as f:
                zf.writestr(info, f.read())
    return buf.getvalue(), [rel for rel, _ in entries]


def build_from_dir(seed_dir: str) -> Bundle:
    with tempfile.TemporaryDirectory(prefix='arcium_bundle_') as work:
        canon = canonicalize(seed_dir, work)
        data, files = zip_dir(canon)
        return Bundle(data, sha256(data), read_header(canon), files)


def extract(data: bytes, dest: str) -> None:
    with zipfile.ZipFile(io.BytesIO(data)) as zf:
        root = os.path.realpath(dest)
        for member in zf.namelist():
            target = os.path.realpath(os.path.join(dest, member))
            if target != root and not target.startswith(root + os.sep):
                raise BundleError(f'unsafe path in zip: {member}')
        zf.extractall(dest)


def build_from_zip(data: bytes) -> Bundle:
    with tempfile.TemporaryDirectory(prefix='arcium_bundle_zip_') as work:
        raw = os.path.join(work, 'raw')
        os.makedirs(raw)
        try:
            extract(data, raw)
        except zipfile.BadZipFile as exc:
            raise BundleError(f'not a zip file: {exc}') from None
        top = raw
        entries = os.listdir(raw)
        if len(entries) == 1 and os.path.isdir(os.path.join(raw, entries[0])) \
                and not os.path.exists(os.path.join(raw, 'seed.header')):
            top = os.path.join(raw, entries[0])
        return build_from_dir(top)
