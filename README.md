# Duo Crawler (Rust)

A fast, resumable Duolingo follower/following network crawler written in Rust. It crawls social connections, stores them in SQLite, and provides a built-in web UI for control, live logs, profile lookup, and exports.

> Note: A Python reference implementation exists in [`python-example/`](./python-example). This Rust version is a clean reimplementation focused on speed, reliability, and simple deployment (native or Docker).

## Features

- **Fast concurrent crawling** (Tokio async + bounded parallelism)
- **Follower/following graph crawl** (both directions, followers-only, or following-only)
- **Traversal modes:** BFS, DFS, FIFO, Random
- **Resumable checkpoints** (stop/restart and resume from SQLite queue)
- **Skip already-scanned profiles** for fast depth expansion
- **SQLite (WAL)** storage for users + directed follow edges
- **Web UI** (single binary, embedded static page)
  - live status + logs
  - start/resume/stop
  - settings editor
  - profile explorer (with course list)
  - export buttons
- **Headless mode** for Docker/server use (`--headless` / `DUO_HEADLESS=1`)
- **Auto-start** on boot (`--autostart` / `DUO_AUTOSTART=1`)
- **Exports:** CSV edge list, JSON, GraphML, GEXF, and a standalone HTML map
- **Cluster mode (primary/worker)** over HTTP for distributed crawling (optional)
- **Discord webhook** progress notifications (optional)
- **Gephi streaming** push support (optional module)
- **Docker + docker-compose** and **GitHub Actions** image build workflow

## Quick start (native)

```bash
# Requires Rust toolchain
cargo run --release -- --data-dir ./data
# Open http://localhost:8000
```

### Useful CLI flags / env vars

- `--host` / `DUO_HOST` (default `0.0.0.0`)
- `--port` / `DUO_PORT` (default `8000`)
- `--data-dir` / `DUO_DATA_DIR` (default `.`)
- `--headless` / `DUO_HEADLESS=1` (no browser needed; API still served)
- `--autostart` / `DUO_AUTOSTART=1` (start crawl/worker automatically on boot)
- `--start-username` / `DUO_START_USERNAME`
- `DUO_JWT_TOKEN` (optional; can also be set in UI/settings)

## Docker

### Build and run with docker compose

```bash
docker compose up --build -d
# Open http://localhost:8000
```

Data (SQLite DB + settings) is persisted in `./data`.

### Headless Docker example

```yaml
services:
  duo-crawler:
    build: .
    ports:
      - "8000:8000"
    volumes:
      - ./data:/data
    environment:
      - DUO_DATA_DIR=/data
      - DUO_HEADLESS=1
      - DUO_AUTOSTART=1
      - DUO_START_USERNAME=DuoOwl
      # - DUO_JWT_TOKEN=...   # optional (needed for followers/following lists)
```

## Getting a Duolingo JWT token (optional but recommended)

Follower/following endpoints may require authentication. To get a token:

1. Log in to https://www.duolingo.com
2. Open browser DevTools → Application/Storage → Cookies → `https://www.duolingo.com`
3. Copy the `jwt_token` cookie value
4. Paste it into the Web UI Settings (or set `DUO_JWT_TOKEN`)

The token is stored locally in `duolingo_crawler_settings.json` inside the data directory.

## Web UI & API

The web UI is served at `/` and uses a small JSON API:

- `GET /api/status` — status + DB stats + checkpoint + workers
- `GET/POST /api/settings` — read/update settings
- `GET /api/logs?since=<seq>` — incremental logs
- `POST /api/crawl/start` — start a new crawl
- `POST /api/crawl/resume` — resume from checkpoint
- `POST /api/crawl/stop` — request stop (checkpoint saved)
- `POST /api/db/clear` — clear database (when stopped)
- `GET /api/profile/:username` — live profile lookup (falls back to DB cache)
- `GET /api/export/{csv,json,graphml,gexf,html}` — download exports
- `POST /api/cluster/lease` / `POST /api/cluster/submit` — cluster worker endpoints
- `POST /api/discord/webhook-test` — test webhook

## Cluster mode (optional)

The crawler supports a simple HTTP primary/worker model:

- **Primary**: owns the SQLite DB and crawl queue/checkpoint. Exposes `/api/cluster/lease` and `/api/cluster/submit`.
- **Worker**: polls the primary for task batches, crawls them concurrently, and submits results back.

Configure in Settings:
- On primary: `cluster_mode = primary`
- On worker: `cluster_mode = worker`, set `cluster_primary_url` to the primary (e.g. `http://100.x.y.z:8000`), and use the same `cluster_secret` if set.

This is intentionally simple (HTTP + JSON) so it works across Tailscale/LAN without extra infra.

## Exports

- **CSV**: directed edge list (`source,target`)
- **JSON**: users + edges
- **GraphML / GEXF**: for Gephi/yEd/Cytoscape
- **HTML map**: self-contained force-directed viewer (node-limited for browser performance)

## Data layout

In the data directory:
- `duolingo_network.db` — SQLite database (WAL mode)
- `duolingo_crawler_settings.json` — saved settings

## GitHub Actions

A workflow is included at [`.github/workflows/docker-image.yml`](./.github/workflows/docker-image.yml) to build and push a multi-arch image to GHCR on pushes to `main`/`master`.

## Development notes

- Rust 1.88+ (edition 2021)
- Main crates: `axum`, `tokio`, `reqwest`, `rusqlite`, `serde`
- The web UI is embedded via `include_str!` (no Node build step)

## License

MIT (see [`python-example/LICENSE`](./python-example/LICENSE) for the original example's license context).
