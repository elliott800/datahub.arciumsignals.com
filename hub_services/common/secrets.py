"""Read credentials the site stores encrypted (table `credentials`,
AES-256-GCM, key ARCIUM_SECRET_KEY — see arciumsignals/src/lib/secrets.ts)."""
from __future__ import annotations

import base64
import json
import os
import re

from cryptography.hazmat.primitives.ciphers.aead import AESGCM

from hub_services.common import paths, pg


def _key() -> bytes:
    raw = (os.environ.get('ARCIUM_SECRET_KEY') or paths.hub_settings().get('secret_key') or '').strip()
    if not raw:
        env_file = os.path.join(paths.SITE_DIR, '.env.local')
        try:
            with open(env_file, encoding='utf-8') as f:
                for line in f:
                    m = re.match(r'\s*ARCIUM_SECRET_KEY\s*=\s*(.+?)\s*$', line)
                    if m:
                        raw = m.group(1).strip().strip('"').strip("'")
        except FileNotFoundError:
            pass
    key = bytes.fromhex(raw) if re.fullmatch(r'[0-9a-fA-F]{64}', raw) else base64.b64decode(raw or '')
    if len(key) != 32:
        raise RuntimeError('ARCIUM_SECRET_KEY (32 bytes) is required to read stored credentials')
    return key


def open_sealed(ciphertext: str, iv: str, tag: str):
    ct = base64.b64decode(ciphertext) + base64.b64decode(tag)
    return json.loads(AESGCM(_key()).decrypt(base64.b64decode(iv), ct, None).decode('utf-8'))


def credential(credential_id: str) -> dict:
    with pg.conn() as c:
        row = c.execute('SELECT ciphertext, iv, tag FROM credentials WHERE id = %s', (credential_id,)).fetchone()
    if not row:
        raise ValueError(f'credential {credential_id} not found')
    value = open_sealed(row['ciphertext'], row['iv'], row['tag'])
    if not isinstance(value, dict):
        raise ValueError('credential is not an object')
    return value
