"""Turn a hook's output into warehouse rows, and read checkpoints back.

normalize() flattens any valid output to (part, idx, idx_time, data) rows;
write() then stores each part in the most compact store that fits it:
  OHLCV frame with a time index         -> wh_ohlcv   (one row per bar)
  numeric Series / frame, time index    -> wh_values  (one row per column per time)
  anything else, and record-mode runs   -> wh_records (JSON)
Each stored stream is registered in wh_series (row counts feed the storage planner).
"""
from __future__ import annotations

import json
import math
from datetime import date, datetime

import numpy as np
import pandas as pd

from hub_services.common import pg
from hub_services.common.pg import Jsonb

_BATCH = 500


class InvalidOutput(Exception):
    pass


def output_kind_of(out) -> str:
    if isinstance(out, pd.Series):
        return 'series'
    if isinstance(out, pd.DataFrame):
        return 'frame'
    if isinstance(out, dict) and out:
        return 'frames'
    if isinstance(out, (list, tuple)) and out and all(isinstance(v, pd.DataFrame) for v in out):
        return 'frames'
    raise InvalidOutput(
        f'output must be a pandas Series, DataFrame, or a non-empty collection of DataFrames; '
        f'got {type(out).__name__}')


def _scalar(v):
    if v is None or v is pd.NaT:
        return None
    if isinstance(v, (np.generic,)):
        v = v.item()
    if isinstance(v, float) and (math.isnan(v) or math.isinf(v)):
        return None
    if isinstance(v, (pd.Timestamp, datetime, date)):
        return pd.Timestamp(v).isoformat()
    if isinstance(v, (str, int, float, bool)):
        return v
    try:
        if pd.isna(v):
            return None
    except (TypeError, ValueError):
        pass
    try:
        json.dumps(v)
        return v
    except TypeError:
        raise InvalidOutput(f'value {v!r} ({type(v).__name__}) is not JSON-serializable') from None


def _index_keys(index: pd.Index) -> tuple[list[str], list[datetime | None]]:
    if not index.is_unique:
        raise InvalidOutput('index must be unique')
    if isinstance(index, pd.DatetimeIndex):
        if index.tz is None:
            raise InvalidOutput('DatetimeIndex must be timezone-aware')
        utc = index.tz_convert('UTC')
        return [ts.isoformat() for ts in utc], [ts.to_pydatetime() for ts in utc]
    return [str(v) for v in index], [None] * len(index)


def _frame_rows(part: str, df: pd.DataFrame) -> list[tuple]:
    idx, idx_time = _index_keys(df.index)
    cols = [str(c) for c in df.columns]
    rows = []
    for i, values in enumerate(df.itertuples(index=False, name=None)):
        rows.append((part, idx[i], idx_time[i], {c: _scalar(v) for c, v in zip(cols, values)}))
    return rows


def normalize(out, declared_kind: str) -> list[tuple]:
    """-> [(part, idx, idx_time, data_dict)] or raise InvalidOutput. A branch's
    terminals become parts named by their path below the hook ('income',
    'AAPL/income', ...); fetch_data() has already enforced the data contract."""
    if declared_kind == 'frames' and isinstance(out, dict) and not out:
        return []                  # nothing new since the last run
    kind = output_kind_of(out)
    if kind != declared_kind:
        raise InvalidOutput(f'hook declares {declared_kind!r} output but fetch returned {kind!r}')
    rows: list[tuple] = []

    def visit(node, part: str) -> None:
        if isinstance(node, (list, tuple)):
            node = {str(i): v for i, v in enumerate(node)}
        if isinstance(node, pd.Series):
            idx, idx_time = _index_keys(node.index)
            rows.extend((part, idx[i], idx_time[i], {'value': _scalar(v)}) for i, v in enumerate(node.tolist()))
        elif isinstance(node, pd.DataFrame):
            rows.extend(_frame_rows(part, node))
        elif isinstance(node, dict):
            for name, child in node.items():
                visit(child, f'{part}/{name}' if part else str(name))
        else:
            raise InvalidOutput(f'part {part!r} ends in {type(node).__name__}')

    visit(out, '')
    return rows


def checkpoints(hook_id: str) -> dict[str, datetime]:
    """Latest stored index time per part (update-mode rows only), across stores."""
    with pg.conn() as c:
        res = c.execute(f"""
            SELECT part, MAX(t) AS t FROM (
              SELECT part, last_ts AS t FROM {pg.tbl('series')}
              WHERE hook_id = %s AND store IN ('ohlcv', 'values') AND last_ts IS NOT NULL
              UNION ALL
              SELECT part, MAX(idx_time) FROM {pg.tbl('records')}
              WHERE hook_id = %s AND run_key = '' AND idx_time IS NOT NULL GROUP BY part
            ) x GROUP BY part
        """, (hook_id, hook_id)).fetchall()
    return {r['part']: r['t'] for r in res}


# ── typed stores ─────────────────────────────────────────────────────────────

OHLC = {'open', 'high', 'low', 'close'}
OHLCV = OHLC | {'volume'}


def _numeric(v) -> bool:
    return v is None or (isinstance(v, (int, float)) and not isinstance(v, bool))


def store_for(part_rows: list[tuple], run_key: str) -> str:
    """Pick the store for one part's rows: 'ohlcv', 'values' or 'json'."""
    if run_key or any(r[2] is None for r in part_rows):
        return 'json'
    cols = set().union(*(r[3].keys() for r in part_rows))
    if not all(_numeric(v) for r in part_rows for v in r[3].values()):
        return 'json'
    if OHLC <= cols <= OHLCV:
        return 'ohlcv'
    return 'values'


def series_id(c, hook_id: str, part: str, field: str, store: str) -> int:
    return c.execute(f"""
        INSERT INTO {pg.tbl('series')} (hook_id, part, field, store) VALUES (%s, %s, %s, %s)
        ON CONFLICT (hook_id, part, field, store) DO UPDATE SET store = EXCLUDED.store
        RETURNING series_id
    """, (hook_id, part, field, store)).fetchone()['series_id']


def _bump(c, sid: int, times: list[datetime]) -> None:
    if times:
        c.execute(f"""
            UPDATE {pg.tbl('series')} SET n_rows = n_rows + %s,
                   first_ts = LEAST(first_ts, %s), last_ts = GREATEST(last_ts, %s)
            WHERE series_id = %s
        """, (len(times), min(times), max(times), sid))


def _insert_ohlcv(c, sid: int, rows: list[tuple]) -> list[datetime]:
    done = []
    for start in range(0, len(rows), _BATCH):
        chunk = rows[start:start + _BATCH]
        params = []
        for _part, _idx, ts, d in chunk:
            params.extend([sid, ts, d.get('open'), d.get('high'), d.get('low'), d.get('close'), d.get('volume')])
        res = c.execute(f"""
            INSERT INTO {pg.tbl('ohlcv')} (series_id, ts, open, high, low, close, volume)
            VALUES {','.join(['(%s,%s,%s,%s,%s,%s,%s)'] * len(chunk))}
            ON CONFLICT (series_id, ts) DO NOTHING RETURNING ts
        """, params).fetchall()
        done.extend(r['ts'] for r in res)
    return done


def _insert_values(c, sid: int, points: list[tuple[datetime, float | None]], revise: bool = False) -> list[datetime]:
    """Insert points; with revise, a point already stored takes the new value when it differs (revised data)."""
    done = []
    on_conflict = (f"DO UPDATE SET value = EXCLUDED.value WHERE {pg.tbl('values')}.value IS DISTINCT FROM EXCLUDED.value"
                   if revise else 'DO NOTHING')
    for start in range(0, len(points), _BATCH):
        chunk = points[start:start + _BATCH]
        params = [x for p in chunk for x in (sid, p[0], p[1])]
        res = c.execute(f"""
            INSERT INTO {pg.tbl('values')} (series_id, ts, value)
            VALUES {','.join(['(%s,%s,%s)'] * len(chunk))}
            ON CONFLICT (series_id, ts) {on_conflict} RETURNING ts
        """, params).fetchall()
        done.extend(r['ts'] for r in res)
    return done


def _insert_json(c, hook_id: str, rows: list[tuple], run_key: str) -> list[datetime]:
    done = []
    for start in range(0, len(rows), _BATCH):
        chunk = rows[start:start + _BATCH]
        params = []
        for part, idx, idx_time, data in chunk:
            params.extend([hook_id, part, run_key, idx, idx_time, Jsonb(data)])
        res = c.execute(f"""
            INSERT INTO {pg.tbl('records')} (hook_id, part, run_key, idx, idx_time, data)
            VALUES {','.join(['(%s,%s,%s,%s,%s,%s)'] * len(chunk))}
            ON CONFLICT (hook_id, part, run_key, idx) DO NOTHING
            RETURNING COALESCE(idx_time, fetched_at) AS t
        """, params).fetchall()
        done.extend(r['t'] for r in res)
    return done


def write(hook_id: str, rows: list[tuple], run_key: str, revise: bool = False) -> int:
    """Store rows in the compact store that fits each part; existing points are
    never overwritten, except with revise (a revisable key: values that changed are
    rewritten). Returns the number of rows (bars / points) inserted or changed."""
    if not rows:
        return 0
    by_part: dict[str, list[tuple]] = {}
    for r in rows:
        by_part.setdefault(r[0], []).append(r)
    inserted = 0
    with pg.conn() as c:
        for part, prow in by_part.items():
            store = store_for(prow, run_key)
            if store == 'ohlcv':
                sid = series_id(c, hook_id, part, '', 'ohlcv')
                times = _insert_ohlcv(c, sid, prow)
                _bump(c, sid, times)
                inserted += len(times)
            elif store == 'values':
                fields = sorted(set().union(*(r[3].keys() for r in prow)))
                for field in fields:
                    points = [(r[2], r[3].get(field)) for r in prow if field in r[3]]
                    sid = series_id(c, hook_id, part, field, 'values')
                    times = _insert_values(c, sid, points, revise)
                    _bump(c, sid, times)
                    inserted += len(times)
            else:
                sid = series_id(c, hook_id, part, '', 'json')
                times = _insert_json(c, hook_id, prow, run_key)
                _bump(c, sid, times)
                inserted += len(times)
    return inserted
