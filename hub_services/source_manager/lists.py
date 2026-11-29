"""Watchlists and collections, and the one-recorder-per-asset rule.

Lists (wh_lists, wh_list_members):
  fund        a fund's holdings, named after the fund (SPY, QQQ, IWO ...); members follow its
              latest holdings
  collection  a list of lists, e.g. a collection of ETFs; its member lists' tickers are the ETFs
              themselves
  discord     the assets of the Discord trading forums
  manual      made by hand
Every list has a category and tags (futures, swaps, options, collections ...) that people can
change; settings only fill them in when a list is first made. A list with record = true puts its
symbols on the recording watchlist (wh_watchlist), tagged 'list:<name>'.

One recorder per asset (settings "recorders"): for each asset class, a preference order of
(connection, key). An asset is recorded by the first source in that order that serves it (an
enabled candle hook with stored bars); the other sources' candle hooks for that asset are
disabled (their stored bars stay). While no preferred source serves it yet, the fallbacks keep
recording, so there are no gaps.
"""
from __future__ import annotations

import re

from hub_services.common import pg

SCHEMA = """
CREATE TABLE IF NOT EXISTS wh_lists (
  name        text PRIMARY KEY,
  kind        text NOT NULL DEFAULT 'manual',   -- fund | collection | discord | manual | tracker
  category    text,
  tags        text[] NOT NULL DEFAULT '{}',
  record      boolean NOT NULL DEFAULT true,
  provider    text,                             -- fund holdings source (ssga, nasdaq, vanguard, sec)
  description text,
  created_at  timestamptz NOT NULL DEFAULT now(),
  updated_at  timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS wh_list_members (
  list_name   text NOT NULL REFERENCES wh_lists(name) ON DELETE CASCADE,
  member      text NOT NULL,                    -- a symbol, or a list name when member_type = 'list'
  member_type text NOT NULL DEFAULT 'symbol',   -- symbol | list
  asset_kind  text NOT NULL DEFAULT 'stocks',   -- stocks | etfs (which source key records it)
  added_at    timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (list_name, member)
);
ALTER TABLE wh_hooks ADD COLUMN IF NOT EXISTS disabled_by text;   -- 'recorders' when this rule turned it off
"""

KINDS = ('fund', 'collection', 'discord', 'manual', 'tracker')   # tracker: see trackers.py
FUND_DEFAULTS = {'category': 'Fund holdings', 'tags': ['fund', 'stocks']}


# ── pure rules (tested without a database) ────────────────────────────────────
def _classes(prefs: dict) -> list[tuple[str, list]]:
    """The asset classes of the recorder preferences ('_doc' and other _ keys are notes)."""
    return [(k, v) for k, v in (prefs or {}).items() if not k.startswith('_') and isinstance(v, list)]


def canonical(asset_class: str, instrument: str) -> str:
    """One name per asset across sources: BTC-USD / BTCUSD -> BTCUSD, eur_usd -> EUR_USD."""
    s = str(instrument or '').strip().upper()
    if asset_class == 'crypto':
        return re.sub(r'[-_/]', '', s)
    return s


def recorder_plan(prefs: dict[str, list[list[str]]], hooks: list[dict], blocked: set[str] = frozenset()) -> dict:
    """Which candle hooks to disable so each asset has one recorder.

    prefs    {asset_class: [[connection, key], ...]} best first
    hooks    [{hook_id, connection, key, instrument, enabled, has_bars}]
    blocked  connections that can't serve right now (e.g. Webull with no token): never chosen
    -> {'disable': [hook_id], 'enable': [hook_id], 'recorder': {(class, symbol): connection}}
    A higher-preference source that has hooks but no bars yet doesn't take over; the asset keeps
    its current fallback until the preferred source has stored bars."""
    rank = {}
    for cls, order in _classes(prefs):
        for i, (conn, key) in enumerate(order):
            rank[(conn, key)] = (cls, i)
    by_asset: dict[tuple[str, str], list[dict]] = {}
    for h in hooks:
        r = rank.get((h['connection'], h['key']))
        if r:
            by_asset.setdefault((r[0], canonical(r[0], h['instrument'])), []).append({**h, '_rank': r[1]})
    disable, enable, recorder = [], [], {}
    for asset, hs in by_asset.items():
        serving = sorted({h['_rank'] for h in hs if h['has_bars'] and h['connection'] not in blocked})
        if not serving:
            # nobody has bars yet (or the best is blocked): every candidate keeps trying
            enable += [h['hook_id'] for h in hs if not h['enabled'] and h['connection'] not in blocked
                       and h.get('auto_disabled')]
            continue
        best = serving[0]
        recorder[asset] = next(h['connection'] for h in hs if h['_rank'] == best)
        for h in hs:
            if h['_rank'] > best and h['enabled']:
                disable.append(h['hook_id'])
            elif h['_rank'] < best and not h['enabled'] and h.get('auto_disabled') and h['connection'] not in blocked:
                enable.append(h['hook_id'])     # a better source came back: let it try again
            elif h['_rank'] == best and not h['enabled'] and h.get('auto_disabled'):
                enable.append(h['hook_id'])
    return {'disable': sorted(set(disable)), 'enable': sorted(set(enable)), 'recorder': recorder}


def expand(lists: dict[str, dict]) -> dict[str, dict[str, str]]:
    """{list name: {symbol: asset_kind}} for every list, collections expanded to their lists'
    own tickers (a collection of ETFs records the ETFs; each fund list records its holdings)."""
    out: dict[str, dict[str, str]] = {}
    for name, lst in lists.items():
        syms: dict[str, str] = {}
        for m in lst.get('members', []):
            if m.get('member_type') == 'list':
                syms[m['member'].upper()] = 'etfs'
            else:
                syms[m['member'].upper()] = m.get('asset_kind', 'stocks')
        out[name] = syms
    return out


# ── database ──────────────────────────────────────────────────────────────────
def ensure_schema() -> None:
    with pg.conn() as c:
        c.execute(SCHEMA)
        # fund:<X> tags from the old fund watching become list:<X>
        c.execute("""UPDATE wh_watchlist SET sources = ARRAY(
                       SELECT CASE WHEN s LIKE 'fund:%%' THEN 'list:' || substr(s, 6) ELSE s END FROM unnest(sources) s)
                     WHERE EXISTS (SELECT 1 FROM unnest(sources) s WHERE s LIKE 'fund:%%')""")


def upsert_list(name: str, kind: str, category: str | None = None, tags: list[str] | None = None,
                record: bool | None = None, provider: str | None = None, description: str | None = None) -> None:
    """Make the list if it's new; category, tags and record are only filled in where empty, so
    what people set is kept."""
    if kind not in KINDS:
        raise ValueError(f'kind must be one of {", ".join(KINDS)}')
    with pg.conn() as c:
        c.execute("""
            INSERT INTO wh_lists (name, kind, category, tags, record, provider, description)
            VALUES (%s, %s, %s, %s, COALESCE(%s, true), %s, %s)
            ON CONFLICT (name) DO UPDATE SET
              kind = EXCLUDED.kind,
              category = COALESCE(wh_lists.category, EXCLUDED.category),
              tags = CASE WHEN cardinality(wh_lists.tags) = 0 THEN EXCLUDED.tags ELSE wh_lists.tags END,
              provider = COALESCE(EXCLUDED.provider, wh_lists.provider),
              description = COALESCE(wh_lists.description, EXCLUDED.description),
              updated_at = now()
        """, (name, kind, category, list(tags or []), record, provider, description))


def edit_list(name: str, category: str | None = None, tags: list[str] | None = None,
              record: bool | None = None, description: str | None = None) -> dict:
    with pg.conn() as c:
        r = c.execute("""
            UPDATE wh_lists SET category = COALESCE(%s, category), tags = COALESCE(%s, tags),
                   record = COALESCE(%s, record), description = COALESCE(%s, description), updated_at = now()
            WHERE name = %s RETURNING name, kind, category, tags, record, description
        """, (category, [str(t).strip().lower() for t in tags] if tags is not None else None, record,
              description, name)).fetchone()
    if not r:
        raise KeyError(f'no list named {name!r}')
    return r


def set_members(name: str, members: list[tuple[str, str, str]]) -> dict:
    """Make the list's members exactly these (member, member_type, asset_kind)."""
    want = {m.upper() if t == 'symbol' else m: (t, k) for m, t, k in members}
    with pg.conn() as c:
        have = {r['member'] for r in c.execute("SELECT member FROM wh_list_members WHERE list_name = %s", (name,))}
        for m, (t, k) in want.items():
            c.execute("""INSERT INTO wh_list_members (list_name, member, member_type, asset_kind) VALUES (%s, %s, %s, %s)
                         ON CONFLICT (list_name, member) DO UPDATE SET member_type = EXCLUDED.member_type,
                           asset_kind = EXCLUDED.asset_kind""", (name, m, t, k))
        gone = sorted(have - set(want))
        if gone:
            c.execute("DELETE FROM wh_list_members WHERE list_name = %s AND member = ANY(%s)", (name, gone))
    return {'added': len(set(want) - have), 'removed': len(gone)}


def add_members(name: str, symbols: list[str], asset_kind: str = 'stocks') -> int:
    with pg.conn() as c:
        n = 0
        for s in {str(x).strip().upper() for x in symbols if str(x).strip()}:
            n += c.execute("""INSERT INTO wh_list_members (list_name, member, asset_kind) VALUES (%s, %s, %s)
                              ON CONFLICT DO NOTHING""", (name, s, asset_kind)).rowcount
    return n


def remove_members(name: str, members: list[str]) -> int:
    with pg.conn() as c:
        return c.execute("DELETE FROM wh_list_members WHERE list_name = %s AND upper(member) = ANY(%s)",
                         (name, [str(m).strip().upper() for m in members])).rowcount


def all_lists() -> dict[str, dict]:
    with pg.conn() as c:
        rows = c.execute("SELECT name, kind, category, tags, record, provider, description, updated_at "
                         "FROM wh_lists ORDER BY kind, name").fetchall()
        mem = c.execute("SELECT list_name, member, member_type, asset_kind FROM wh_list_members "
                        "ORDER BY list_name, member").fetchall()
    out = {r['name']: {**r, 'members': []} for r in rows}
    for m in mem:
        if m['list_name'] in out:
            out[m['list_name']]['members'].append({k: m[k] for k in ('member', 'member_type', 'asset_kind')})
    return out


def sync(funds: dict[str, str], declared: dict[str, dict], fund_members: dict[str, set[str]]) -> dict:
    """Fund lists from the latest holdings, declared lists (collections, Discord) from settings,
    then the recording watchlist from every list with record = true."""
    from hub_services.source_manager import watchlist
    for fund, provider in funds.items():
        upsert_list(fund, 'fund', provider=provider, **FUND_DEFAULTS)
        if fund in fund_members:            # holdings not fetched yet: change nothing
            set_members(fund, [(t, 'symbol', 'stocks') for t in sorted(fund_members[fund])])
    for name, spec in (declared or {}).items():
        upsert_list(name, spec.get('kind', 'manual'), spec.get('category'), spec.get('tags'),
                    spec.get('record'), description=spec.get('description'))
        members = [(m, 'list', 'etfs') for m in spec.get('lists', [])]
        for kind in ('stocks', 'etfs'):
            members += [(s, 'symbol', kind) for s in spec.get(kind, [])]
        if members:
            set_members(name, members)
    lists = all_lists()
    syms = expand(lists)
    added = dropped = 0
    for name, lst in lists.items():
        tag = f'list:{name}'
        want = syms[name] if lst['record'] else {}
        for kind in ('stocks', 'etfs'):
            group = sorted(s for s, k in want.items() if k == kind)
            if group:
                added += watchlist.add(group, tag, by='lists', kind=kind)
        with pg.conn() as c:
            stale = [r['symbol'] for r in c.execute(
                "SELECT symbol FROM wh_watchlist WHERE %s::text = ANY(sources) AND NOT (symbol = ANY(%s::text[]))",
                (tag, sorted(want))).fetchall()]
        dropped += watchlist.remove(stale, tag) if stale else 0
    return {'lists': len(lists), 'added': added, 'dropped': dropped,
            'funds_with_holdings': sorted(fund_members)}


def candle_hooks(prefs: dict[str, list[list[str]]]) -> list[dict]:
    """Every candle hook of the sources named in the recorder preferences, with whether it holds bars."""
    pairs = sorted({(conn, key) for _, order in _classes(prefs) for conn, key in order})
    if not pairs:
        return []
    with pg.conn() as c:
        return c.execute("""
            SELECT h.hook_id, h.connection_name AS connection, h.key,
                   COALESCE(h.params->>'instrument', h.params->>'ticker') AS instrument, h.enabled,
                   COALESCE(h.disabled_by = 'recorders', false) AS auto_disabled,
                   EXISTS (SELECT 1 FROM wh_series s WHERE s.hook_id = h.hook_id AND s.n_rows > 0) AS has_bars
            FROM wh_hooks h
            WHERE (h.connection_name, h.key) IN (SELECT * FROM unnest(%s::text[], %s::text[]))
        """, ([p[0] for p in pairs], [p[1] for p in pairs])).fetchall()


def apply_recorders(prefs: dict[str, list[list[str]]], blocked: set[str] = frozenset(), log=print) -> dict:
    """Disable every asset's lower-preference candle hooks once a better source records it, and
    re-enable hooks this rule disabled when their source is the best one left."""
    plan = recorder_plan(prefs, candle_hooks(prefs), set(blocked))
    with pg.conn() as c:
        if plan['disable']:
            c.execute("UPDATE wh_hooks SET enabled = false, disabled_by = 'recorders', updated_at = now() "
                      "WHERE hook_id = ANY(%s)", (plan['disable'],))
        if plan['enable']:
            c.execute("UPDATE wh_hooks SET enabled = true, disabled_by = NULL, updated_at = now() "
                      "WHERE hook_id = ANY(%s)", (plan['enable'],))
    if plan['disable'] or plan['enable']:
        log(f"recorders: {len(plan['disable'])} hooks handed to a preferred source, {len(plan['enable'])} re-enabled")
    by_source: dict[str, int] = {}
    for conn in plan['recorder'].values():
        by_source[conn] = by_source.get(conn, 0) + 1
    return {'disabled': len(plan['disable']), 'enabled': len(plan['enable']), 'assets_by_recorder': by_source}
