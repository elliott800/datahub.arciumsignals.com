# Deploying datahub.arciumsignals.com

Deployed with the server's standard tooling (`add-site`, `git-update`, the `_manage` panel),
the same way as discordhub.arciumsignals.com. Everything it needs is in [site.config.json](site.config.json).

| PM2 app | What it does |
|---|---|
| `datahub.arciumsignals.com` | `hub_server.py`: public pages on 127.0.0.1:8091; nginx proxies the domain to it |
| `datahub.arciumsignals.com-source-manager` | `hub_services/source_manager`: fetches the source catalog into the `wh_*` tables |
| `datahub.arciumsignals.com-seed-warehouse` | `hub_services/seed_warehouse`: validates seed uploads into versioned `wh_seeds` |
| `datahub.arciumsignals.com-tick-recorder` | `hub_services/tick_recorder`: OANDA's price stream, every tick with up to 7 bid/ask levels and liquidity, into `data/ticks/` (compressed daily files, kept 365 days); `hub_services/common/ticks.py` builds tick bars from them |

The hub services work in the **arciumsignals site's database**, so deploy the site first.
This repo gets no database of its own (`"database": false`).

## First deploy

1. DNS: A record `datahub.arciumsignals.com` -> your server's IP address.
2. Push this repo to GitHub, then on the server: `sudo clone-site datahub.arciumsignals.com <repo url>`
3. Create `hub_services/hub.settings` from [hub_services/hub.settings.example](hub_services/hub.settings.example):
   - `database_url`: the site's `DATABASE_URL` (in the site's `.env`)
   - `secret_key`: the site's `ARCIUM_SECRET_KEY`, needed to read credentials entered on the site
   - `credentials`: the platform data-source keys (oanda, fred, edgar)

   It's listed under `persist`, so redeploys never overwrite it. Then `sudo restart-site datahub.arciumsignals.com`.
4. HTTPS: `get-ssl` runs automatically; if DNS wasn't ready, run `sudo get-ssl datahub.arciumsignals.com` later.

## Updates

Push to GitHub and run on the server:

```bash
sudo git-update datahub.arciumsignals.com
```

## Watchdog and status

`hub_server.py` watches the background services: one that stops ticking for 5 minutes (crashed, hung,
or pm2 gave up on it) is restarted with `pm2 restart <site>-<process>`, at most once per 15 minutes.
`https://datahub.arciumsignals.com/status` shows each service's state, seconds since its last tick,
its counters and recent restarts (never errors or settings).

## Ticks and order books

- **Ticks** start when the tick recorder starts: OANDA keeps no tick history. Files are
  `data/ticks/oanda_practice/<PAIR>/<UTC day>.csv.gz` (listed under `persist`, so updates keep them).
  `../venv/bin/python -m hub_services.common.ticks info` lists them;
  `../venv/bin/python -m hub_services.common.ticks bars EUR_USD 100 --start 2026-11-02 --csv out.csv` builds tick bars.
- **Order and position books**: `orderbook` / `positionbook` hooks (every 20 minutes) for the 14 pairs OANDA
  publishes them for; stored in the warehouse like other hooks.

## Useful commands

```bash
pm2 logs datahub.arciumsignals.com-source-manager
cd /var/www/datahub.arciumsignals.com/app
../venv/bin/python hub_services/source_manager/submit.py status
../venv/bin/python hub_services/seed_warehouse/seed_warehouse.py --cmd list
```

More in [hub_services/readmes/HUB_SERVICES_GUIDE.md](hub_services/readmes/HUB_SERVICES_GUIDE.md).

## Run locally

```bash
python hub_server.py                                    # http://127.0.0.1:8091
python hub_services/source_manager/source_manager.py    # etc.; finds ../../arciumsignals/.env.local itself
```
