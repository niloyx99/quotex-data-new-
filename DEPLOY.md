# Deploy Quotex live feed (NOT Vercel)

This app is a **long-running** Python HTTP + Quotex WebSocket worker.
Use Railway, Render, Fly.io, or any VPS — not Vercel.

## Required env vars

```
QUOTEX_EMAIL=...
QUOTEX_PASSWORD=...
HOST=0.0.0.0
OPEN_BROWSER=0
PORT=8787
# optional
MONGODB_URI=
```

Cloud platforms usually set `PORT` for you.

## Railway

1. New project → Deploy from GitHub → `niloyx99/quotex-data-new-`
2. Add env vars above
3. Public URL example: `https://YOUR-APP.up.railway.app/?symbol=EURUSD_otc&history=100`
4. Point QX backend `MARKET_DATA_URL` to that base URL (no trailing path)

## Render

1. New → Web Service → connect this repo
2. Runtime: Docker (uses `Dockerfile`)
3. Set the same env vars
4. Use the Render URL as `MARKET_DATA_URL`

## Docker (VPS / local)

```bash
docker build -t quotex-data .
docker run --rm -p 8787:8787 \
  -e QUOTEX_EMAIL=... \
  -e QUOTEX_PASSWORD=... \
  -e HOST=0.0.0.0 \
  quotex-data
```

## Local

```bash
# optional: HOST=127.0.0.1 OPEN_BROWSER=1
python view_data.py
# or run-viewer.bat
```

## Vercel (experimental)

Build entrypoint is configured in `pyproject.toml` → `app:app`.

Set env on Vercel project:
`QUOTEX_EMAIL`, `QUOTEX_PASSWORD`, optional `MONGODB_URI`.

Redeploy after push. Live WebSocket may still be flaky on serverless —
prefer Railway/Render for production feed.
