"""Postgres access for hub services — the site's own database (arcium_hub).
Hub tables are plain wh_* names; schema.sql in this folder owns their DDL."""
from __future__ import annotations

import os

import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb  # noqa: F401  (re-exported for callers)

from hub_services.common import paths

MACHINE_NAME = paths.host_name()   # process_state identity for this hub host
_SCHEMA_SQL = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'schema.sql')
_schema_ready = False


def tbl(table: str) -> str:
    return f'"wh_{table}"'


def conn():
    """Context-managed connection: dict rows, commits on clean exit."""
    return psycopg.connect(paths.database_url(), row_factory=dict_row)


def pg_enabled() -> bool:
    return True


def ensure_schema() -> None:
    global _schema_ready
    if _schema_ready:
        return
    with open(_SCHEMA_SQL, encoding='utf-8') as f:
        ddl = f.read()
    with conn() as c:
        # Daemons start together; serialize the DDL (it drops/recreates views).
        c.execute("SELECT pg_advisory_xact_lock(hashtext('hub_services:schema'))")
        c.execute(ddl)
    _schema_ready = True
