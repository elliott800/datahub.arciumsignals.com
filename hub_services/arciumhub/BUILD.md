# arcium_hub: build and integration notes

Session of 2026-10-12. For building on the home machine and integrating with the Arcium Signals services project. The hub itself runs on the server; the work is built at home.

## 1. What this is

`arcium_hub` is a data hub plus a broker hub with its own API. It exists to support Arcium Signals (Stripe billing, Discord bot, admin dashboard, Monday.com / WordPress / Claude API integrations).

- **Data hub:** every feed ends in `DataCapsule.mount()` under the single root `data/`. Sources keep their native structure; the hub only records how their ids map to canonical keys.
- **Broker hub:** copies of the broker API adapter, one per client, each using that client's own account number and API key from their settings file. Order submission stays compatible with the existing `OandaBrokerApi`.

## 2. Files delivered

| File | Purpose | Status |
|---|---|---|
| `hub_contracts.py` | Manifests, conformity check, unique refs, registry, portfolio, spread splitting | Written, tested |
| `hub_submission.py` | Mandatory submission gate for source and broker APIs | Written, tested |
| `test_hub_contracts.py`, `test_hub_submission.py` | 28 tests | 28/28 pass |
| `arcium_build.py` | Scaffold, venv, install, preflight, run tests | Written; scaffold and preflight tested, install and pytest steps not run here |
| `BUILD.md` | This file | |

Your existing files, unchanged: `data_capsule.py`, `oanda_source_api.py`, `oanda_broker_api.py`.

Tests were run here with a small stand-in runner because pytest could not be installed. Run them under real pytest on the home machine (`python arcium_build.py` does this).

Not provided and required: `super_classes/data_tree.py`, `super_classes/source_api_connector.py`, `super_classes/broker_api_connector.py`, `functions/functions.py`. The build reports these as MISSING until you copy yours in.

## 3. Key design

### 3.1 One lookup key for every feed

```
domain:source_key/native_id   ->   data/<domain>/<source_key>/<native_id>
```

Examples: `levels:ca__oanda/EUR_USD`, `macro:hub__fred/DGS10`, `social:ca__x_pro/@federalreserve`, `weather:hub__noaa/KATL_temp`.

Domains: `levels`, `book`, `derivs`, `spreads`, `macro`, `fundamental`, `social`, `text`, `weather`, `exhaust`, `signals`. `engine` is hub-computed and never source-written.

### 3.2 Availability time on every domain

Each frame's time column (the one the capsule trims on) is `available_at`, never the event time. A manifest must state what it means; the conformity check rejects an empty rule, unsorted times, and any event time later than the time column (look-ahead).

| Domain | `available_at` means |
|---|---|
| levels | bar close (open + interval) |
| book | snapshot capture time |
| derivs | quote time |
| spreads | latest `available_at` among the legs |
| macro | release time; revisions are new vintage rows |
| fundamental | filing or acceptance time; restatements are new rows |
| social | post time plus ingest delay; edits and deletes are new rows |
| text | publication time plus ingest delay |
| weather | forecast issue time, not valid time |
| exhaust | time the hub first collected it |
| signals | time computed |

### 3.3 Instrument and broker are one unique reference

`InstrumentRef(instrument, broker_key, source_key)`: trade key `broker_key:INSTRUMENT`, data key `levels:source_key/INSTRUMENT`. GBP_USD on two brokers is two refs sharing `.instrument`; `Portfolio.venues("GBP_USD")` returns them for comparison and arbitrage.

Client-facing rule: adding an instrument to a portfolio requires both a broker specification and a source specification, both registered, and both usable by that user.

### 3.4 Spread instrument

A synthetic instrument of signed-weight legs (`SpreadDefinition`). Buying N units sends `N * weight` to each leg: positive weights buy, negative weights sell; selling the spread reverses it. Legs may sit on different brokers.

- Rounding is half away from zero; legs below the broker minimum are dropped; residuals are returned, not lost.
- `unwind_orders` produces reverse orders for legs that filled when another leg failed.
- Only unit weights are implemented. Notional and vol weights raise an error until price conversion is added.
- Orders should be tagged with the spread id, and the spread position kept in hub state (legs net on the broker). Spread units = min over legs of leg inventory / weight.

### 3.5 User-owned keys and visibility

Every `source_key` and `broker_key` is `owner__name` (`ca__acct1`). You cannot register under another user's prefix.

- **Brokers** are always personal: only the owner can add them to a portfolio.
- **Sources** must be registered `public` (any user may add) or `personal` (owner only). There is no default; the submitter chooses.
- The credential log stores `credential_ref` (a vault entry name) and owner, never a secret.

## 4. Submission gate (mandatory for source and broker APIs)

No adapter reaches the registry any other way. Stages, in order; a blocking finding stops the run:

1. **Scan** (file is read, not imported): blocks hardcoded secrets, `eval`/`exec`/`subprocess`/`pickle`/`ctypes`, `os.system`, and random or synthetic data. `verify=False` warns (blocks in strict mode).
2. **Structure:** required methods and leading parameter names (taken from the Oanda adapters). Extra parameters need defaults.
3. **Behaviour** with the user's own credentials: output must pass the manifest check; optional freshness limit; broker balance, positions, price (bid <= ask) and account checks. Then a **bad-credential probe**: an adapter that returns data, a balance or a price when authentication fails is rejected as fabricating.
   Optional order round-trip, practice accounts only.
4. **Register:** key issued, credential reference logged, result appended to the submission log.

The gate is not a sandbox. Submitted code runs on your server, so run stage 3 in a separate process or container before accepting client code.

## 5. Known problems in the current Oanda adapters (they fail the gate)

- `oanda_source_api.py` line ~253: on any error `_get_candle_history` returns seeded random candles. Must raise instead.
- `oanda_broker_api.py`: `get_balance` returns `100000.0`, `current_price` returns `1.0/1.0/1.0`, and `convert_currency` returns the amount unchanged, all on failure. Must raise instead.
- Both files set `verify=False` on the API client. Turn TLS verification back on.
- Oanda candle `time` is the bar open. The capsule trims on the time column, so levels must be mounted with `bar_close_times()` or a mid-bar `release_date` sees an unfinished bar.
- `place_order` uses FOK market orders per leg; spread legs can fill independently (see 3.4).

## 6. Build on the home machine

1. Put these in one folder: `arcium_build.py`, `hub_contracts.py`, `hub_submission.py`, both test files, `data_capsule.py`, `oanda_source_api.py`, `oanda_broker_api.py`.
2. `python arcium_build.py` (Python 3.10+). Use `--skip-install` offline, `--skip-tests` to skip pytest, `--home <path>` to build elsewhere.
3. Copy your `super_classes/` and `functions/` into the scaffolded packages; re-run until preflight shows no MISSING.
4. Per client, copy `config/clients/example_client.toml` to `<client>.toml` and fill in their account and key. These files hold live secrets: they are `.gitignore`d and set owner-only on Mac and Linux. On Windows keep that folder out of synced or shared locations.
5. Fix the adapter problems in section 5, then submit each adapter through `SubmissionGate`.

## 7. Integration with Arcium Signals (planned, layout not confirmed)

The Arcium Signals project layout has not been shared, so none of this is built.

- The hub becomes a package inside the services project and shares its `config/` and logs.
- The Discord bot and admin dashboard call the Hub API; they never touch the capsule or brokers directly.
- Stripe tiers map to entitlements (which source keys and portfolios a user may use); the Stripe webhook updates the entitlement and the Hub API enforces it.
- Client broker settings stay per client, under the services project's config.

## 8. Not built yet

- Hub API (endpoints for Arcium Signals).
- `DataCapsule` wiring: `populate` currently mounts flat `data/levels/<instrument>`; the key grammar needs `data/levels/<source_key>/<instrument>`. `latest_time` and `strip_faster_than` already walk nested leaves, so migrate `populate` and callers together.
- Vault implementation (the gate takes any object with `.get(credential_ref) -> dict`).
- Per-client broker factory and routing by client id.
- Sandboxed execution of the behaviour stage.
- Spread price series mounted in the `spreads` domain and spread position tracking.
- Margin check across all legs before submitting a spread order.
- `build` support for the services project layout (needs the folder listing).
