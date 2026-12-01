# AGENTS.md

Guidance for coding agents working in this repo. See `README.md` and
`server/README.md` for full feature and setup docs.

## What this is

- Root scripts (`engagement_gauge_dev.py`, `lib/`, `event_viewer.py`) process
  openpilot `rlog` files into `engagement_db.json`. They run on the dev machine.
- `server/` is a FastAPI app (dashboards, trends, temperatures, Google sign-in,
  guest links) served at https://openpilotstats.duckdns.org.

## Production VPS

- SSH alias `ubuntu24.04` (Oracle Cloud, user `ubuntu`); the site's DNS points here.
  The separate `vps` alias is a tunnel/jump host, not the web server.
- App lives in `~/opDriveStats` (a git checkout on branch `master`) with its own
  `.venv`. uvicorn binds `127.0.0.1:8000` behind nginx (site `openpilotstats`,
  TLS via certbot; deploy hook `server/certbot-reload-nginx.sh` is installed at
  `/etc/letsencrypt/renewal-hooks/deploy/reload-nginx`).
- Start script: `~/start_opdrivestats.sh`. It also enables the HRR temperature
  replica sync from `goranconnect.duckdns.org`.
- Live data on the VPS that must never be overwritten or deleted:
  `engagement_db.json` (updated by the in-app drive-stats cursor sync),
  `temperature.sqlite3`, `.web_auth.json`, `.web_auth.sqlite3`,
  `.drive_stats_*`, `database_backups/`.

## Deploying

`./deploy_server.sh -s ubuntu24.04 [-R]` rsyncs **only `server/`** with
`--delete`. Anything edited directly in `server/` on the VPS is lost unless it
is first copied back into this repo. Check with a dry run before deploying:

```bash
rsync -anci --delete --exclude=__pycache__ --exclude='*.pyc' server/ ubuntu24.04:opDriveStats/server/
```

Lines that show only `t` (timestamp) are harmless; `*deleting` or `c`/`s`
flags mean real differences. Deploys and restarts affect a live site: ask
the user first.

## Tests

```bash
.venv/bin/python -m unittest discover -s server -p 'test_*.py'
```

Needs `server/requirements.txt` installed (fastapi etc.). There is no local
`.venv` on the dev machine right now. The VPS venv can run the suite:
`ssh ubuntu24.04 'cd ~/opDriveStats && .venv/bin/python -m unittest discover -s server -p "test_*.py"'`.
Some trends tests use fixed dates against the real clock and can start
failing as time passes (e.g. `test_routes_match_and_are_private`).
