-- Hub services schema (database: arcium_hub, shared with the site).
-- Applied idempotently by hub_services.common.pg.ensure_schema().

CREATE EXTENSION IF NOT EXISTS pgcrypto;

-- ── process IPC: health + control for every hub daemon ──────────────────────
CREATE TABLE IF NOT EXISTS wh_process_state (
  machine_name  text NOT NULL,
  process_name  text NOT NULL,
  pid           integer,
  started_at    timestamptz,
  last_tick_at  timestamptz,
  status        text NOT NULL DEFAULT 'running',
  paused        boolean NOT NULL DEFAULT false,
  tick_count    bigint NOT NULL DEFAULT 0,
  summary       jsonb NOT NULL DEFAULT '{}',
  last_error    text,
  PRIMARY KEY (machine_name, process_name)
);

CREATE TABLE IF NOT EXISTS wh_process_control (
  id            bigserial PRIMARY KEY,
  machine_name  text NOT NULL,
  process_name  text NOT NULL,
  command       text NOT NULL,
  args          jsonb NOT NULL DEFAULT '{}',
  requested_by  text,
  status        text NOT NULL DEFAULT 'pending',
  result        jsonb,
  created_at    timestamptz NOT NULL DEFAULT now(),
  claimed_at    timestamptz,
  completed_at  timestamptz
);
CREATE INDEX IF NOT EXISTS wh_process_control_pending_idx
  ON wh_process_control (machine_name, process_name, status, created_at);

-- ── source catalog ───────────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS wh_connections (
  connection_name  text PRIMARY KEY,
  connector_type   text NOT NULL,
  credentials_ref  text NOT NULL,
  owner_username   text,                      -- NULL = platform source (Phase 3)
  origin           text NOT NULL DEFAULT 'platform',
  enabled          boolean NOT NULL DEFAULT true,
  created_at       timestamptz NOT NULL DEFAULT now(),
  updated_at       timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS wh_hooks (
  hook_id          text PRIMARY KEY,
  connection_name  text NOT NULL REFERENCES wh_connections(connection_name),
  key              text NOT NULL,
  params           jsonb NOT NULL DEFAULT '{}',
  output_kind      text NOT NULL,
  mode             text NOT NULL,
  interval_seconds integer NOT NULL,
  enabled          boolean NOT NULL DEFAULT true,
  submitted_by     text,
  next_run_at      timestamptz,
  last_run_at      timestamptz,
  last_status      text,
  last_error       text,
  last_rows        integer,
  created_at       timestamptz NOT NULL DEFAULT now(),
  updated_at       timestamptz NOT NULL DEFAULT now(),
  UNIQUE (connection_name, key, params)
);
CREATE INDEX IF NOT EXISTS wh_hooks_due_idx ON wh_hooks (enabled, next_run_at);
ALTER TABLE wh_hooks ADD COLUMN IF NOT EXISTS bot text;        -- the bot this job belongs to (common/bots.py)
CREATE INDEX IF NOT EXISTS wh_hooks_bot_idx ON wh_hooks (bot);

-- the bot manager (common/bots.py): every scheduled function of the hub, by name
CREATE TABLE IF NOT EXISTS wh_bots (
  name             text PRIMARY KEY,
  kind             text NOT NULL CHECK (kind IN ('collector', 'processor', 'maintenance')),
  source           text NOT NULL DEFAULT 'task',   -- jobs (a family of hooks) | task (a timed task of a process)
  description      text,
  process          text,                           -- the hub process that runs it
  schedule         text,
  interval_seconds integer,
  enabled          boolean NOT NULL DEFAULT true,
  jobs             integer,                        -- job bots: hooks, hooks on, hooks failing
  jobs_on          integer,
  failing          integer,
  last_run_at      timestamptz,
  last_status      text,
  last_error       text,
  last_summary     jsonb,
  next_run_at      timestamptz,
  runs             bigint NOT NULL DEFAULT 0,
  failures         bigint NOT NULL DEFAULT 0,
  registered_at    timestamptz NOT NULL DEFAULT now(),
  updated_at       timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS wh_bot_runs (
  id          bigserial PRIMARY KEY,
  bot         text NOT NULL REFERENCES wh_bots(name) ON DELETE CASCADE,
  started_at  timestamptz NOT NULL DEFAULT now(),
  finished_at timestamptz,
  status      text NOT NULL,
  summary     jsonb,
  error       text
);
CREATE INDEX IF NOT EXISTS wh_bot_runs_bot_idx ON wh_bot_runs (bot, started_at DESC);

CREATE TABLE IF NOT EXISTS wh_records (
  hook_id    text NOT NULL REFERENCES wh_hooks(hook_id) ON DELETE CASCADE,
  part       text NOT NULL DEFAULT '',
  run_key    text NOT NULL DEFAULT '',
  idx        text NOT NULL,
  idx_time   timestamptz,
  data       jsonb NOT NULL,
  fetched_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (hook_id, part, run_key, idx)
);
CREATE INDEX IF NOT EXISTS wh_records_time_idx ON wh_records (hook_id, part, idx_time);

-- ── typed stores ─────────────────────────────────────────────────────────────
-- Update-mode output with a time index is stored compactly instead of as JSON:
--   OHLCV frames             -> wh_ohlcv  (one row per bar, ~110 B with index)
--   numeric Series / frames  -> wh_values (one row per (column, time), ~75 B)
-- wh_records keeps everything else (text values, non-time indexes, record mode).
-- wh_series names each stored stream and carries the counters the storage
-- planner projects from (see source_manager/storage.py).
CREATE TABLE IF NOT EXISTS wh_series (
  series_id   serial PRIMARY KEY,
  hook_id     text NOT NULL REFERENCES wh_hooks(hook_id) ON DELETE CASCADE,
  part        text NOT NULL DEFAULT '',
  field       text NOT NULL DEFAULT '',          -- column for wh_values; '' for ohlcv/json
  store       text NOT NULL CHECK (store IN ('ohlcv', 'values', 'json', 'options')),
  first_ts    timestamptz,
  last_ts     timestamptz,
  n_rows      bigint NOT NULL DEFAULT 0,
  keep_rows   bigint,                             -- current retention limit (NULL = keep all)
  created_at  timestamptz NOT NULL DEFAULT now(),
  UNIQUE (hook_id, part, field, store)
);

CREATE TABLE IF NOT EXISTS wh_ohlcv (
  series_id integer NOT NULL REFERENCES wh_series(series_id) ON DELETE CASCADE,
  ts        timestamptz NOT NULL,
  open      double precision,
  high      double precision,
  low       double precision,
  close     double precision,
  volume    double precision,
  PRIMARY KEY (series_id, ts)
);

-- existing hubs: let wh_series hold the options store too
ALTER TABLE wh_series DROP CONSTRAINT IF EXISTS wh_series_store_check;
ALTER TABLE wh_series ADD CONSTRAINT wh_series_store_check CHECK (store IN ('ohlcv', 'values', 'json', 'options'));

-- option-chain snapshots, one row per strike (source_manager/options_store.py); float4 keeps them compact
CREATE TABLE IF NOT EXISTS wh_options (
  series_id     integer NOT NULL REFERENCES wh_series(series_id) ON DELETE CASCADE,
  ts            timestamptz NOT NULL,          -- snapshot time
  expiry        date NOT NULL,
  side          char(1) NOT NULL,              -- C / P
  strike        real NOT NULL,
  last          real,
  bid           real,
  ask           real,
  volume        real,
  open_interest real,
  iv            real,
  spot          real,                          -- the underlying's price at the snapshot
  PRIMARY KEY (series_id, ts, expiry, side, strike)
);
-- greeks computed from iv at the snapshot (source_manager/options_greeks.py): BSM, vega per vol point, theta per day
ALTER TABLE wh_options ADD COLUMN IF NOT EXISTS delta real;
ALTER TABLE wh_options ADD COLUMN IF NOT EXISTS gamma real;
ALTER TABLE wh_options ADD COLUMN IF NOT EXISTS vega real;
ALTER TABLE wh_options ADD COLUMN IF NOT EXISTS theta real;

CREATE TABLE IF NOT EXISTS wh_values (
  series_id integer NOT NULL REFERENCES wh_series(series_id) ON DELETE CASCADE,
  ts        timestamptz NOT NULL,
  value     double precision,
  PRIMARY KEY (series_id, ts)
);

DROP VIEW IF EXISTS wh_bars;
CREATE VIEW wh_bars AS
  SELECT c.connector_type AS source,
         h.connection_name,
         h.params->>'instrument' AS instrument_name,
         h.params->>'data_rate'  AS data_rate,
         o.ts AS bar_time, o.open, o.high, o.low, o.close, o.volume,
         s.series_id
  FROM wh_ohlcv o
  JOIN wh_series s USING (series_id)
  JOIN wh_hooks h ON h.hook_id = s.hook_id
  JOIN wh_connections c ON c.connection_name = h.connection_name
  WHERE (h.key = 'candles' OR h.key LIKE '%.candles') AND s.part = '';   -- area.candles: composite sources

-- Every stored numeric stream, by name.
CREATE OR REPLACE VIEW wh_series_values AS
  SELECT h.connection_name, h.key, h.params, s.part, s.field, v.ts, v.value, s.series_id
  FROM wh_values v
  JOIN wh_series s USING (series_id)
  JOIN wh_hooks h ON h.hook_id = s.hook_id;

-- ── seed store ───────────────────────────────────────────────────────────────
-- Versions are per (owner, seed name), immutable, deduplicated by hash.
CREATE TABLE IF NOT EXISTS wh_seeds (
  id              uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  owner_username  text NOT NULL,
  seed_name       text NOT NULL,
  version         integer NOT NULL,
  description     text,
  header          jsonb NOT NULL DEFAULT '{}',
  bundle          bytea NOT NULL,
  bundle_hash     text NOT NULL,
  source_hash     text,
  size_bytes      bigint NOT NULL,
  origin          text NOT NULL,
  deleted         boolean NOT NULL DEFAULT false,
  created_at      timestamptz NOT NULL DEFAULT now(),
  UNIQUE (owner_username, seed_name, version),
  UNIQUE (owner_username, seed_name, bundle_hash)
);

-- Raw uploads from the site or a machine; seed_warehouse validates and
-- canonicalizes each one into wh_seeds (status ready) or rejects it.
CREATE TABLE IF NOT EXISTS wh_seed_uploads (
  id              uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  owner_username  text NOT NULL,
  seed_name       text NOT NULL,
  description     text,
  bundle          bytea NOT NULL,
  status          text NOT NULL DEFAULT 'pending',   -- pending | ready | rejected
  reject_reason   text,
  seed_id         uuid REFERENCES wh_seeds(id) ON DELETE SET NULL,
  submitted_by    text,
  created_at      timestamptz NOT NULL DEFAULT now(),
  processed_at    timestamptz
);
CREATE INDEX IF NOT EXISTS wh_seed_uploads_pending_idx ON wh_seed_uploads (status, created_at);

-- ── multi-tenant source catalog (Phase 3) ────────────────────────────────────
-- owner_username NULL = platform source (admin-managed, visible to everyone);
-- otherwise private to that user. origin 'seed' = the connector code comes
-- from one of the owner's seeds (package/primary/source_apis), run in an
-- isolated worker process.
ALTER TABLE wh_connections ADD COLUMN IF NOT EXISTS seed_id uuid;
ALTER TABLE wh_connections ADD COLUMN IF NOT EXISTS seed_class text;
ALTER TABLE wh_connections ADD COLUMN IF NOT EXISTS keys jsonb NOT NULL DEFAULT '{}';
ALTER TABLE wh_connections ADD COLUMN IF NOT EXISTS last_error text;

-- Hooks are shared: one hook per (connection, key, params) however many users
-- want it. A hook runs while it has at least one subscriber.
CREATE TABLE IF NOT EXISTS wh_hook_subscriptions (
  username    text NOT NULL,
  hook_id     text NOT NULL REFERENCES wh_hooks(hook_id) ON DELETE CASCADE,
  created_at  timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (username, hook_id)
);
CREATE INDEX IF NOT EXISTS wh_hook_subscriptions_hook_idx ON wh_hook_subscriptions (hook_id);

-- Hooks defined before subscriptions existed (settings-as-code) belong to the platform.
INSERT INTO wh_hook_subscriptions (username, hook_id)
  SELECT '__platform__', hook_id FROM wh_hooks h
  WHERE NOT EXISTS (SELECT 1 FROM wh_hook_subscriptions s WHERE s.hook_id = h.hook_id)
ON CONFLICT DO NOTHING;

-- wh_clusters (the old cluster_mine) was removed 2026-11-16.
DROP TABLE IF EXISTS wh_clusters;

-- ── data contract ────────────────────────────────────────────────────────────
-- Every hook mounts at one path in the data tree (data/<prefix>/<key path>); paths
-- never overlap. Platform connections mount at their declared path (optionally
-- under path_prefix); private ones under users/<owner>/<connection>/.
ALTER TABLE wh_connections ADD COLUMN IF NOT EXISTS path_prefix text;
ALTER TABLE wh_hooks ADD COLUMN IF NOT EXISTS data_path text;
CREATE UNIQUE INDEX IF NOT EXISTS wh_hooks_data_path_uq ON wh_hooks (data_path) WHERE data_path IS NOT NULL;

-- The source manager's error log: every data-contract violation (a key ending in
-- something other than a Series/DataFrame, missing/unsorted time, bad path, ...).
CREATE TABLE IF NOT EXISTS wh_source_errors (
  id              bigserial PRIMARY KEY,
  at              timestamptz NOT NULL DEFAULT now(),
  connection_name text,
  hook_id         text,
  stage           text NOT NULL,          -- connection | dry_run | run
  data_path       text,                   -- the offending path, e.g. data/macro/x/value
  problem         text NOT NULL
);
CREATE INDEX IF NOT EXISTS wh_source_errors_at_idx ON wh_source_errors (at DESC);

-- CUSIP -> ticker, filled from OpenFIGI by the holdings source (sec.holdings); '' = no US equity ticker.
CREATE TABLE IF NOT EXISTS wh_cusip_tickers (
  cusip     text PRIMARY KEY,
  ticker    text NOT NULL,
  mapped_at timestamptz NOT NULL DEFAULT now()
);

-- Hub-wide settings edited from the site (key -> json). 'storage': budget_gb, min_runway_years,
-- horizon_years, headroom; they override the storage block of source_manager.settings.
CREATE TABLE IF NOT EXISTS wh_settings (
  key         text PRIMARY KEY,
  value       jsonb NOT NULL DEFAULT '{}',
  updated_at  timestamptz NOT NULL DEFAULT now(),
  updated_by  text
);
