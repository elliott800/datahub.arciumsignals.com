# Deploy checklist: datahub.arciumsignals.com

Tick every box, top to bottom. Background and settings: [DEPLOYMENT.md](DEPLOYMENT.md).

## Before
- [ ] On `main`, nothing uncommitted, everything pushed: `git status` is clean and `git log origin/main..` is empty
- [ ] No force-push to `main`, ever. Servers pull fast-forward only; a rewritten history makes the update stop (see Deploy)
- [ ] No secrets in what's going out: `git diff --stat <last deployed commit>` shows no `.env`, keys, databases or settings files
- [ ] Tests pass: `python -m pytest hub_services -q`
- [ ] app.arciumsignals.com is deployed first when both changed
- [ ] Any new `.env` key is already set on the server (`.env` is kept across updates, never overwritten)

## Deploy
- [ ] Server manager, `datahub.arciumsignals.com`, **Git** (or on the server: `sudo git-update <domain>`)
- [ ] Read the log to the end: `/var/log/site-deploys/<domain>.log` ends with `git-update done`
- [ ] `STOPPED` in the log means the server's history diverged from GitHub (a force-push, or a commit made on the server). Nothing changed and the site still runs the old build. Find out why before running `git-update <domain> --force`
- [ ] `local changes to tracked files saved` in the log means someone edited files on the server; the patch is in `/var/backups/git-update/<domain>/`. Commit whatever should stay

## After
- [ ] https://datahub.arciumsignals.com/status shows every service running, last ticks seconds old rather than minutes
- [ ] Today's bar counts look complete; refill any gap the restart left
- [ ] The portal's hub pages still load (they use app.arciumsignals.com's session)
- [ ] `pm2 status`: every process for the site is `online` and its restart count isn't climbing

## If it goes wrong
- [ ] `git revert <bad commit>`, push, **Git** again. Don't reset or force-push `main`
- [ ] The previous build is replaced by the rebuild, so revert rather than wait
