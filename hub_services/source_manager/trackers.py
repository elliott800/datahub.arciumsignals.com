"""Trackers: what gets recorded for which symbols, organised by fund.

A tracker (e.g. "Options") has a record spec (which source key to run for each symbol) and
categories named after the funds they track. A category's members can be:
  list     a whole watchlist (a fund's holdings, e.g. all of DIA)
  top      the top N holdings of a fund by weight ("QQQ#10")
  symbol   one symbol (the fund itself, e.g. UVXY, or any stock)
  exclude  a symbol taken out even though a list or top-N brings it in
Settings create each category once; after that the database is the record (wh_lists of kind
'tracker', named "<tracker>: <fund>"), edited with the hub commands tracker_add / tracker_remove,
so what people change is kept. Each watchlist pass turns a tracker's symbols into hooks
(submitted_by 'tracker:<name>'); a symbol that leaves the tracker has its hook switched off
(its data is kept).
"""
from __future__ import annotations

from hub_services.source_manager import lists

KIND = 'tracker'


def list_name(tracker: str, category: str) -> str:
    return f'{tracker}: {category.upper()}'


def category_members(fund: str, spec: dict) -> list[tuple[str, str, str]]:
    """Settings for one category -> (member, member_type, asset_kind) rows (pure, tested).
    spec: {"holdings": "all" | N, "fund": true (the fund's own symbol), "symbols": [...]}"""
    fund = fund.upper()
    out: list[tuple[str, str, str]] = []
    hold = spec.get('holdings')
    if hold == 'all':
        out.append((fund, 'list', 'etfs'))
    elif isinstance(hold, int) and hold > 0:
        out.append((f'{fund}#{hold}', 'top', 'etfs'))
    if spec.get('fund'):
        out.append((fund, 'symbol', 'etfs'))
    out += [(str(s).upper(), 'symbol', 'stocks') for s in spec.get('symbols', [])]
    return out


def symbols(members: list[dict], list_members, top) -> set[str]:
    """A category's symbols (pure, tested). list_members(name) -> that list's symbols;
    top(fund, n) -> the fund's n largest holdings."""
    out: set[str] = set()
    excluded: set[str] = set()
    for m in members:
        kind, value = m.get('member_type'), m['member']
        if kind == 'list':
            out |= {s.upper() for s in list_members(value)}
        elif kind == 'top':
            fund, n = value.rsplit('#', 1)
            out |= {s.upper() for s in top(fund, int(n))}
        elif kind == 'exclude':
            excluded.add(value.upper())
        else:
            out.add(value.upper())
    return out - excluded


# ── database ──────────────────────────────────────────────────────────────────
def seed(config: dict) -> list[str]:
    """Create the categories settings declare, only where missing. Returns the ones made."""
    have = lists.all_lists()
    made = []
    for tracker, spec in (config or {}).items():
        if tracker.startswith('_'):
            continue
        for fund, cspec in (spec.get('categories') or {}).items():
            name = list_name(tracker, fund)
            if name in have:
                continue
            lists.upsert_list(name, KIND, category=tracker, tags=['tracker', tracker.lower()], record=False,
                              description=cspec.get('description') or f'{tracker} tracking for {fund.upper()}')
            lists.set_members(name, category_members(fund, cspec))
            made.append(name)
    return made


def orphans(config: dict, names: list[str]) -> list[str]:
    """Tracker lists ("<tracker>: <fund>") whose tracker is no longer in settings (pure, tested): a renamed
    or removed tracker records nothing, so its lists would only clutter the Registry."""
    live = {t for t in (config or {}) if not t.startswith('_')}
    return sorted(n for n in names if ': ' in n and n.split(': ', 1)[0] not in live)


def prune(config: dict) -> list[str]:
    """Delete the tracker lists orphans() names. Returns them."""
    from hub_services.common import pg
    gone = orphans(config, [n for n, l in lists.all_lists().items() if l['kind'] == KIND])
    if gone:
        with pg.conn() as c:
            c.execute("DELETE FROM wh_lists WHERE kind = %s AND name = ANY(%s)", (KIND, gone))
    return gone


def resolve(top) -> dict[str, dict[str, list[str]]]:
    """{tracker: {fund: [symbols]}} from the database."""
    every = lists.all_lists()
    member_syms = lambda name: [m['member'] for m in every.get(name.upper(), every.get(name, {})).get('members', [])  # noqa: E731
                                if m.get('member_type', 'symbol') == 'symbol']
    out: dict[str, dict[str, list[str]]] = {}
    for name, lst in every.items():
        if lst['kind'] != KIND or ': ' not in name:
            continue
        tracker, fund = name.split(': ', 1)
        out.setdefault(tracker, {})[fund] = sorted(symbols(lst['members'], member_syms, top))
    return out


def edit(tracker: str, fund: str, add: bool, symbols_: list[str] | None = None, lists_: list[str] | None = None,
         top: dict[str, int] | None = None, remove_category: bool = False) -> dict:
    """tracker_add / tracker_remove: whole watchlists, top-N picks or single symbols in one category
    (made when adding to a category that doesn't exist yet)."""
    name = list_name(tracker, fund)
    if remove_category:
        from hub_services.common import pg
        with pg.conn() as c:
            n = c.execute('DELETE FROM wh_lists WHERE name = %s AND kind = %s', (name, KIND)).rowcount
        return {'category': name, 'removed': bool(n)}
    every = lists.all_lists()
    if name not in every:
        if not add:
            raise KeyError(f'no tracker category {name!r}')
        lists.upsert_list(name, KIND, category=tracker, tags=['tracker', tracker.lower()], record=False,
                          description=f'{tracker} tracking for {fund.upper()}')
        every = lists.all_lists()
    current = {m['member']: (m['member_type'], m['asset_kind']) for m in every[name]['members']}
    changes = [(str(s).upper(), 'symbol', 'stocks') for s in (symbols_ or [])]
    changes += [(str(x).upper(), 'list', 'etfs') for x in (lists_ or [])]
    changes += [(f'{str(f).upper()}#{int(n)}', 'top', 'etfs') for f, n in (top or {}).items()]
    for member, kind, asset in changes:
        if add:
            if kind == 'top':           # one top-N per fund: a new N replaces the old one
                for m in [m for m, (k, _) in current.items() if k == 'top' and m.split('#')[0] == member.split('#')[0]]:
                    current.pop(m)
            current[member] = (kind, asset)            # also undoes an earlier exclude
        elif kind == 'symbol' and current.get(member, ('',))[0] != 'symbol':
            current[member] = ('exclude', 'stocks')      # brought in by a list or top-N: exclude it
        else:
            current.pop(member, None)
            if kind == 'top':
                for m in [m for m, (k, _) in current.items() if k == 'top' and m.split('#')[0] == member.split('#')[0]]:
                    current.pop(m)
    lists.set_members(name, [(m, k, a) for m, (k, a) in current.items()])
    return {'category': name, 'members': sorted(f'{k}:{m}' for m, (k, _) in current.items())}
