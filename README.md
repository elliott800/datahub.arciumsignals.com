# datahub.arciumsignals.com

The Arcium Data Hub: it records market, economic and company data from public and licensed sources, keeps it
point-in-time in PostgreSQL, and serves it to the Arcium site and API. It is a midend project. What it records
and how it is used is in [DATAHUB.md](DATAHUB.md); how it is deployed is in [DEPLOYMENT.md](DEPLOYMENT.md).

This repository is public and open to collaborators. It holds the plumbing only: recording, storage and serving.

## Layout

| Path | What it is |
|---|---|
| `hub_server.py`, `web/` | The Data Hub's own pages (status and docs), served on 127.0.0.1:8091 behind nginx. |
| `hub_services/source_manager/` | The recorder. It runs each recording job (a "hook") on its schedule and writes the `wh_*` tables. |
| `hub_services/source_manager/broker/` | One connector per data source (`<name>_source_api.py`); the registry finds them on its own. |
| `hub_services/source_manager/databot/` | The Data Hub bot (the `datahub` connection): stats, filing ticks, seasonals and crisis flags calculated from the warehouse. |
| `hub_services/seed_warehouse/` | Checks uploaded seed data and stores it as versioned `wh_seeds`. |
| `hub_services/tick_recorder/` | Records a price stream tick by tick into compressed daily files under `data/ticks/`. |
| `hub_services/scanners/` | One-off backfills (option end-of-day history). |
| `hub_services/common/` | Shared helpers: database access, paths, intervals, ticks. |
| `deploy/` | The nginx site and the update script used on the server. |

Each service has its tests beside it (`test_*.py`). Run them with `python -m pytest hub_services`.

## Data

All data lives in the Arcium site's database, in the `wh_*` tables (recording jobs, series, bars, values, records,
options). This repo has no database of its own. Timestamps are stored in UTC, and a value becomes visible only
from the moment it was public.

## Rules for contributors

- **No secrets in git:** credentials and database settings go in `hub_services/hub.settings`, which is git-ignored.
  Start from [hub_services/hub.settings.example](hub_services/hub.settings.example). Data-source keys are entered
  on the site, never committed.
- **Plumbing only:** trading strategies, models, scanners that pick trades, and their results are not part of this
  repo and must not be added to it.
- **Adding a source:** add `hub_services/source_manager/broker/<name>_source_api.py` with its tests, then
  describe what it records in [DATAHUB.md](DATAHUB.md).

## License

MIT, see [LICENSE](LICENSE).
