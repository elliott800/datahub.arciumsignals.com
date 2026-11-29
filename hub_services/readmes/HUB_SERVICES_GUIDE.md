# Hub services

The universal processes every user shares. They live in the datahub repo
(`datahub.arciumsignals.com/datahub/hub_services/`); run every command below
from that repo's root. They run on the hub — the host that
serves the site — and work directly in the site's database (`arcium_hub`,
`wh_*` tables). Optimization machines never talk to them; machines talk only
to the site API, authenticated with their machine key.

| process | job |
|---|---|
| `source_manager` | runs the source catalog: hooks fetch data on a schedule into compact stores (`wh_ohlcv` bars, `wh_values` numeric series, `wh_records` JSON); prunes to the storage plan |
| `seed_warehouse` | validates uploaded seeds into immutable, per-owner versions in `wh_seeds`; imports platform seeds from the seed library |

```
python hub_services/source_manager/source_manager.py [--once]
python hub_services/seed_warehouse/seed_warehouse.py [--once]
```

## Configuration

- `hub_services/hub.settings` (git-ignored): `host_name`, optional
  `site_dir` / `controller_dir` / `seed_library_dir` (found automatically when
  they're in an ancestor folder, as locally), optional
  `database_url` (defaults to `DATABASE_URL` in `arciumsignals/.env.local`),
  and `credentials` blocks for platform data sources. Connections reference
  them as `hub.settings:<block>`; secrets never go into the database.
- Per-service settings live next to each script (`*.settings`).
- Schema: `hub_services/common/schema.sql`, applied idempotently on start.

## Health and control

Each process writes `wh_process_state` every tick and polls
`wh_process_control` for commands (`pause`, `resume`, `reload`, plus its own).
The site's **Admin → Hub services** panel shows health and sends
pause/resume/reload. From a shell, the CLIs send commands the same way and run
them in-process if the daemon isn't running.

## Source catalog

A connection is a named, credentialed instance of a connector type. A hook is
`(connection, key, params)` + `mode` (`update` incremental / `record`
snapshots) + interval. Every connector implements one method,
`fetch(key, params, since)`, which may return only a pandas Series, a
DataFrame, or a collection of DataFrames; anything else is rejected.

```
python hub_services/source_manager/submit.py connection add --name oanda_practice --type oanda --credentials hub.settings:oanda
python hub_services/source_manager/submit.py add --connection oanda_practice --key candles --grid "{\"instrument\":[\"EUR_USD\"],\"data_rate\":\"*\"}"
python hub_services/source_manager/submit.py list | status | run|enable|disable|remove <hook_id>
```
New data source: drop `source_manager/broker/<name>_source_api.py` with a
`SourceConnector` subclass and a `register(registry)` function.

### Users, sharing, and seed sources

- **Platform sources** (`owner_username` NULL) are added by an admin
  (portal → Data sources, or `POST /api/admin/sources`) and visible to everyone.
- **Private sources** come from a user's own seed: a `SourceApiConnector`
  class in the seed's `package/primary/source_apis/`, run by connector type
  `seed` in an **isolated worker process** (`source_manager/seed_worker.py`)
  that has no database access. The hub runtime refuses bars without real
  timestamps, so a seed's synthetic fallback data is never stored.
- **Hooks are shared**: one hook per (connection, key, params) however many
  users want it. Users subscribe (`wh_hook_subscriptions`); a hook runs while
  it has at least one subscriber. Hooks from `source_manager.settings` are
  subscribed by `__platform__`.
- **Credentials** entered on the site are stored encrypted (`credentials`
  table, `ARCIUM_SECRET_KEY`); connections reference them as `credential:<id>`.
- The site talks to source_manager through `wh_process_control` commands
  (`add_connection`, `remove_connection`, `subscribe`, `unsubscribe`,
  `inspect_seed`) and waits for the result (`arciumsignals/src/lib/hub.ts`).

## Seeds

Users upload seeds in the portal; machines upload seeds collected from a silo
via `POST /api/machine/seeds`. Both land in `wh_seed_uploads` as pending;
`seed_warehouse` canonicalizes (nested `package/primary/{broker_apis,source_apis}`,
`settings/`), strips credentials, validates, and stores a version — or rejects
the upload with a reason the portal shows. Machines plant a version by id:
`select_seed.py --seed_bundle_url .../api/machine/seeds/<id>` (machine-key headers).

```
python hub_services/seed_warehouse/seed_warehouse.py --cmd list
python hub_services/seed_warehouse/seed_warehouse.py --cmd import --args "{\"path\":\"C:/path/seed\",\"name\":\"my_seed\",\"owner\":\"someuser\"}"
python hub_services/seed_warehouse/seed_warehouse.py --cmd export|delete|purge|scan ...
```

Silo hygiene (loose seed-package copies in silos) is machine-side:
`python arcium_controller/controller/scripts/silo_hygiene.py audit | clean [--apply]`.

## Accounts and optimization machines

A user creates an **account** (profile menu → Accounts): broker + broker
credentials (encrypted on the site) + one of their seeds + a data source +
the data rates to run as stacks. The site places it on the least-loaded
online machine (`accounts / capacity`; online = heartbeat within 120 s); if
none has room it stays `pending` and is placed when one does.

On each worker, `machine_heartbeat.py` runs `controller/scripts/account_reconcile.py`
every ~30 s on a background thread:

| Account state | What the worker does |
|---|---|
| new | `ensure_workspace.py` (creates `arcium_controller/<user>/` + Postgres tables) → `create_silo.py` with the seed bundle → writes the account's keys into every `trader.settings` → `add_stack.py` per rate → reports `ready` |
| seed changed | `select_seed.py --seed_bundle_url` (silo + stacks) |
| rates added | `add_stack.py` for the missing ones |
| removed | `remove_silo.py` → site deletes the account and its credential |

The silo's `.account.json` ties the folder to the account id; folders without
a matching marker are never touched. Failures report `error` (visible in the
Accounts modal) and retry after 5 minutes.

Admin → Machine keys sets each machine's **capacity** and whether it **takes
accounts**. Set `"accounts": {"enabled": false}` in a machine's
`controller/machine.settings` to stop it reconciling entirely.


## Data sources

| connection | type | data | credentials |
|---|---|---|---|
| `oanda_practice` | oanda | forex candles, 28 majors/crosses x 17 rates (M1 to M); order and position books | `hub.settings:oanda` |
| `fred` | fred | ~40 economic series (rates, inflation, labour, growth, money, FX); each new reading also goes to the articles as a macro release | `hub.settings:fred` → free key from fred.stlouisfed.org |
| `sec_edgar` | edgar | `facts`: reported XBRL statements for the watched stocks; `filings`: every filing per ticker with its events (daily); `latest`: new filings market-wide every 5 minutes | `hub.settings:edgar` → `user_agent: "Name email"` (SEC requirement) |
| `yahoo` | yahoo | one source, five areas (keys `<area>.<key>`): `stocks.candles` / `stocks.fundamentals` / `stocks.valuation`, `etfs.candles`, `fx.candles` (EUR_USD), `crypto.candles` (BTC-USD), `options.chain` (record-mode snapshots) | none (unofficial; personal research use) |
| `webull` | webull | one source, four areas under `data/webull/`: `stocks.candles`, `etfs.candles` (need Webull's Stock Quotes subscription), `crypto.candles`, `options.contracts`; M1..M bars | `hub.settings:webull` {app_key, app_secret, token_dir}; token from a one-time 2FA approval in the Webull app, refreshed daily |
| `cftc_cot` | cftc | weekly Commitments of Traders for currency, gold, oil, S&P futures | none |

The whole catalog lives in `source_manager/source_manager.settings` (`connections` + `hooks`);
it is applied on start and on **reload** and is idempotent — edit it to add sources or
instruments. A connection whose credentials are missing is skipped (logged) until they are
filled in. Stored streams by name: `wh_bars` (candles) and `wh_series_values` (numeric).

## Recording rules

- **Spot data down to the minute, nothing finer.** The rate ladder (`source_manager/rate_plan.py`)
  runs M1 to M; seconds bars (S5 to S30) are never recorded, and the ones recorded before
  2026-11-02 were deleted. Tests that need finer data pull it live.
- **Ticks are the one exception.** The tick recorder (`tick_recorder/tick_recorder.py`, pm2
  `<site>-tick-recorder`) keeps every OANDA price change with its order-book depth as compressed
  daily files (`data/ticks/<connection>/<INSTRUMENT>/<day>.csv.gz`), not in Postgres, for building
  tick data. `hub_services/common/ticks.py` reads them back.
- **One recorder per asset** (settings `recorders`): stocks and ETFs Webull, then Yahoo; FX OANDA,
  then Yahoo; crypto Webull, then Yahoo. Once the preferred source has bars for an asset, the other
  sources' candle hooks for it are switched off (their bars are kept). The rule runs right after
  the settings sync, so a restart doesn't switch fallbacks back on.
- **Watchlists, not fund watching.** Every tracked fund's holdings are a watchlist named after the
  fund; collections group lists; every list has a category and tags (`list_create`, `list_edit`,
  `list_add`, `list_remove`). Lists with `record` on put their symbols on the recording watchlist.

## Trackers

A tracker decides what is recorded for which symbols, organised in categories **named after the funds
they track** (`source_manager/trackers.py`; settings `trackers`). A category holds whole watchlists, the
top N holdings of a fund by weight, single symbols, and exclusions. Settings make each category once;
after that the database is the record and people edit it:

```
trackers        {tracker?}                                     each category's symbols
tracker_add     {tracker, category, symbols?, lists?, top?: {fund: n}}
tracker_remove  {tracker, category, symbols?, lists?, top?, category_only?}
```

Removing a symbol that a list or top-N brings in excludes it. Every watchlist pass turns each tracker's
symbols into its record hook (`submitted_by tracker:<name>`); a symbol that leaves has its hook switched
off (data kept).

**Options** tracker: DIA (every holding), QQQ / IWO / SPY (top 10 each), UVXY, SVXY, USO, GLD (the funds'
own options); Yahoo option chains, every expiry and every strike (`options.chain` with `expiries: "all"`,
stored at `options/<ticker>/all`), once a day.

## Filings, news and macro releases

EDGAR filings are tagged with events: `material_transaction` (8-K 1.01, 1.02, 2.01, 2.03, 2.04),
`merger_acquisition`, `dividend` / `special_dividend`, `legal`, `earnings`, `bankruptcy`,
`insider_buy` / `insider_sell`, `insider_sale_notice`, `large_holder`, `report`. An 8-K's press
release (exhibit 99.x) is read with it, so news only in the release is tagged too.

- `sec_edgar.filings` per ticker, daily (the watched stocks).
- `sec_edgar.latest` market-wide from EDGAR's latest-filings feed every 5 minutes (8-K, 425, S-4,
  DEFM14A, SC TO-T, SC 14D9, SC 13D): new releases within minutes.

**Articles** (`wh_articles`, `source_manager/articles.py`) are the place for news releases:

| kind | written by |
|---|---|
| `press_release` | EDGAR, from each 8-K's exhibit 99.x, with the filing's events and tickers |
| `macro_release` | FRED, each new reading as it is first published ("CPI: 324.4 for 2026-09-01") |
| `news` | any other feed, through the hub command `articles_add` |

```
articles_add  {articles: [{title, published_at, key|url, source?, kind?, symbols?, events?, summary?, body?, data?}]}
articles      {symbol?, kind?, event?, words?, since?, limit?, with_body?}
```
An article's `key` (or URL) makes adding idempotent: the same release is stored once.

## Storage: 5-year plan

`storage` in `source_manager.settings` sets the disk budget for the whole hub database
(`budget_gb`, default 8), the projection horizon (`horizon_years`, 5) and the slack kept
free for Postgres (`headroom`, 15%). Every 6 hours the source manager:

1. projects each stream's rows at the horizon — nominal growth for bars (FX ~120 h/week,
   stocks 252 days/yr), measured growth (last 365 days) for everything else;
2. picks one retention cap `keep_rows` so the projected total fits the budget — slow
   streams (hourly+ bars, economic data, filings) never reach it and keep full history;
   only the fastest bars are trimmed;
3. deletes rows beyond the cap, oldest first.

`keep_rows` never drops below `min_keep_rows` (5000 — what training needs);
if that can't fit, the plan is flagged **over budget** and new hooks are refused.

```
python hub_services/source_manager/submit.py storage           # projection + plan
python hub_services/source_manager/submit.py storage --apply   # ... and prune now
```

## Point-in-time data and the DataCapsule contract

Stored rows are stamped when the data became **available**, not by the period it
describes, so a backtest's `DataCapsule` never shows a number before it was public:

| source | stamp | `period` column |
|---|---|---|
| OANDA / Yahoo candles | bar open (engine convention) | — |
| FRED | first-release publication date + 1 day (ALFRED initial release; revisions ignored) | observation date |
| EDGAR | first filing date + 1 day (later restatements ignored) | period end |
| Yahoo statements | period end + 45 days, or fetch time if seen sooner | period end |
| Yahoo valuation | fetch time | — |
| CFTC COT | Friday 21:30 UTC (Tuesday as-of + 3 days) | as-of date |

Rows released together (one filing / one vintage) are ordered by period and offset by
microseconds. Every new hook's dry run must pass `source_manager/capsule_check.py`: a
timezone-aware, unique, ascending time index; nothing stamped more than a day in the
future; and the engine's own `DataCapsule` (vendored in `seed_runtime/super_classes/`,
keep in sync with the silo engine) trimming it correctly at several dates. A connector
that stamps by period, or returns unsorted data, is rejected before anything is stored.

## The data contract: one `data` tree

Source APIs, the engine's `DataCapsule` and the source manager share one contract,
`super_classes/data_tree.py` (identical copies in every silo/stack `primary/`, in
`zips/silo-empty.zip`, and in `source_manager/seed_runtime/super_classes/`).

- **All data lives under `data/`.** Below it, string keys (letters, digits, `_ . + -`)
  form a tree you walk by path: `data/fx/EUR_USD/M5`, `data/macro/fred/DGS10`,
  `data/fundamentals/AAPL/income`, `data/levels/EUR_USD` (the trader's bars),
  `data/engine/vol_weights` (backtest tables).
- **Every key ends in a Series or DataFrame** (a collection of DataFrames is a branch).
  A key that ends in anything else — a float, a dict of floats, a list, a string, None —
  is a violation, wherever it is buried.
- **Every terminal carries time**: a DatetimeIndex or a `time` column, unique and ascending.

Enforcement:

| where | how |
|---|---|
| hub connector (`broker/base.py`) | each `KeySpec` declares `path`, e.g. `fx/{instrument}/{data_rate}`; a connection whose keys lack a valid path is refused. The source manager only reads through `fetch_data()`, which checks the whole output at its path. |
| source manager | each hook gets one `data_path` (private connections under `users/<owner>/<connection>/`); overlapping paths are refused; every dry run and every scheduled run is checked; the dry run also mounts and trims the output in the real `DataCapsule`. |
| engine `SourceApiConnector` | `store()` turns standard results into frames (price → one row `time,bid,ask,mid`; margin/pips → one row; book gets `time`), refuses anything else, and refuses bars without real timestamps (no synthetic data). `data_branch()` returns a snapshot ready to mount. |
| engine `DataCapsule` | `mount(path, value)` / `walk(path)` only; data outside `data/` and values that break the contract are refused. Non-data objects (API connectors) go in `capsule.source_references`. Times compare in the capsule's timezone (default America/New_York): naive engine times and UTC hub data line up. |

Violations go to the **source manager error log**: table `wh_source_errors` and
`source_manager/source_errors.log` (repeats of the same failure are recorded once an hour);
`python hub_services/source_manager/submit.py errors` lists them. Engine-side refusals are
logged to the `arcium.data_contract` logger and raised as `DataContractError`.


## One source, one connector (CompositeConnector)

When a source has several areas (Yahoo's stocks, ETFs, currencies, crypto, options),
write one `CompositeConnector` made of `SubApi` classes (broker/base.py) instead of
one connector per area. People then see one connection whose keys read
`<area>.<key>`; each area is a small class with its own `keys()` and `fetch()`.
Each area (`yahoo.stocks`, `yahoo.etfs`, ...) is its own connection.

Renaming a key: implement `renamed_key(old_key, params)` on the connector. At
startup the source manager moves every hook on the old key, with its stored data,
to the new name (catalog.rename_hook) before applying settings.
