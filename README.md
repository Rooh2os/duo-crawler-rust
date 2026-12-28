# Duo Crawler (Rust)

A fast, resumable Duolingo follower/following graph crawler written in Rust. It crawls social connections concurrently, stores profiles and directed follow edges in SQLite, and serves an embedded single-binary web UI with live logs, telemetry, profile inspection, exports, Gephi streaming, Discord notifications/commands and primary/worker clustering.

> A Python reference implementation is kept in [`python-example/`](./python-example). This Rust version reimplements its feature set with a faster async crawler, compact profile storage, a modern embedded UI and native or Docker/headless deployment.

## Feature overview

- **Fast concurrent crawling** — Tokio async bounded parallelism (1–128 workers), batched writes and compact raw profile storage.
- **Crawl modes** — followers-only, following-only or both; BFS, DFS, FIFO and random traversal orders.
- **Limits & caching** — max depth, max profiles, infinite mode, resumable SQLite checkpoints, and skip-already-scanned with instant cached depth expansion.
- **Simulation mode** — deterministic synthetic profiles and edges for offline testing without a JWT or network requests.
- **Profile viewer** — live lookup with SQLite fallback, V1 + V2 course merging (including Chess, Math and Music), crowns/subject fields, raw JSON, overview and clickable follower/following lists with navigation history.
- **Frontier backfill** — enrich previously discovered outer-edge users with full profile/streak/course data without marking them as crawled.
- **Exports** — CSV edge list, JSON, GraphML, GEXF and standalone interactive HTML map.
- **Gephi integration** — live node/edge streaming during crawls, full SQLite snapshot push, connection test, workspace clear and a Gephi pull-stream URL at `/api/gephi/stream`.
- **Discord integration** — webhook and/or bot delivery with rich progress embeds, periodic updates, classified log forwarding, slash command registration, two-way slash/gateway/REST chat commands and an in-app command console.
- **Cluster mode** — primary/worker coordination over HTTP; workers lease batches and submit results, primary gates leasing while a crawl is active, tracks worker speeds/leases, and automatically wakes/sleeps workers on crawl start/stop.
- **Modular plugins** — Gephi, Discord, Cluster, Profile Viewer and Exports can be toggled at runtime via UI or API, and disabled via env vars.
- **Settings tools** — import, export (credentials excluded) and reset (preserves JWT, node name and DB filename) from UI or API; stored JWT is never returned raw.
- **Embedded web UI** — zero external CDN/build dependencies, fully responsive, with dashboard caveats, plugin toggles, telemetry, cluster cards, logs filtering/follow, integration panels and API help.
- **Deployment** — native binary, generic headless Docker usage, `docker-compose.yml` with persistent data volume, and a GitHub Actions multi-arch GHCR image workflow.

## Quick start (native)

```bash
# Requires Rust 1.88+
cargo run --release -- --data-dir ./data
# Open http://localhost:8000
```

### CLI flags / environment variables

| Flag | Env | Description |
|---|---|---|
| `--host` | `DUO_HOST` | Bind host (default `0.0.0.0`) |
| `--port` | `DUO_PORT` | Bind port (default `8000`) |
| `--data-dir` | `DUO_DATA_DIR` | Directory for SQLite DB and settings JSON (default `.`) |
| `--headless` | `DUO_HEADLESS=1` | Headless mode; API is still served unless `DUO_NO_API=1` |
| `--autostart` | `DUO_AUTOSTART=1` | Auto-start crawl (primary) or worker loop on boot |
| `--start-username` | `DUO_START_USERNAME` | Override starting username on boot |

Additional environment overrides:

- `DUO_JWT_TOKEN` — provide JWT without using the UI
- `DUO_USE_SIMULATION=1` — force simulation mode
- `DUO_PLUGIN_CLUSTER=0|1`, `DUO_PLUGIN_GEPHI=0|1`, `DUO_PLUGIN_DISCORD=0|1`, `DUO_PLUGIN_VIEWER=0|1`, `DUO_PLUGIN_EXPORTS=0|1`
- `RUST_LOG` — tracing filter (e.g. `info,duo_crawler=debug`)

## Docker

### Docker Compose

```bash
docker compose up --build -d
# UI: http://localhost:8015  (host 8015 → container 8000)
```

SQLite data and settings persist in `./data`. Stop stopping/flushing is handled gracefully via `tini` and SIGTERM handling.

### Generic / headless Docker example

```bash
docker build -t duo-crawler .
docker run -d --name duo-crawler \
  -p 8015:8000 \
  -v "$PWD/data:/data" \
  -e DUO_DATA_DIR=/data \
  -e DUO_HEADLESS=1 \
  -e DUO_AUTOSTART=1 \
  -e DUO_START_USERNAME=DuoOwl \
  -e DUO_JWT_TOKEN=... \
  duo-crawler
```

Use `-e DUO_NO_API=1` with `DUO_HEADLESS=1` to run without even the API server (crawl/worker only). In worker mode the node starts its worker loop on boot and waits to be woken by the primary.

## Getting a Duolingo JWT token

Follower/following endpoints require a JWT. To obtain one:

1. Log in at https://www.duolingo.com
2. Open browser DevTools → Application/Storage → Cookies → `https://www.duolingo.com`
3. Copy the `jwt_token` cookie value
4. Paste it into Settings in the web UI, or set `DUO_JWT_TOKEN`

The token is stored locally in `duolingo_crawler_settings.json` inside the data directory. The API only returns a masked preview. Profile lookup uses the public username endpoint and does not require a token.

## Web UI

Tabs:

- **Crawler** — target/direction/order/limits, simulation toggle, start/resume/stop, backfill, DB clear, exports, Gephi quick push, live stats/speed/queue/checkpoint/progress, plugin quick toggles and filterable auto-follow activity log with clear.
- **Profile Viewer** — search, back/forward history, profile header badges, overview, courses table, raw JSON, following/followers tables with clickable navigation and “Use for crawl”.
- **Gephi** — pull stream URL/copy, live toggle, host/port/workspace, test, full snapshot push, clear workspace.
- **Discord** — webhook/bot/channel/prefix/periodic/log-level configuration, test/status/sync actions and command console.
- **Cluster** — role, primary URL, node name/secret, batch/TTL, connect test, wake/sleep, live cluster telemetry and worker table.
- **Settings** — modular plugin cards, JWT/DB storage, import/export/reset settings.
- **API / Help** — endpoint reference, CLI/env reference and crawling tips.

## HTTP API

- `GET /healthz`
- `GET /api/status?since=<seq>` — status, stats, cluster telemetry, plugins, checkpoint, incremental logs and (on first poll) masked settings
- `GET/POST /api/settings`, `GET /api/settings/export`, `POST /api/settings/import`, `POST /api/settings/reset`
- `GET /api/plugins`, `POST /api/plugins/toggle` (`{id, enabled}`)
- `GET /api/logs?since=<seq>`, `POST /api/logs/clear`, `GET /api/client-ip`
- `POST /api/crawl/{start,resume,stop,backfill}`, `POST /api/db/clear`
- `GET /api/profile?username=<name>` and `GET /api/profile/<name>`
- `GET /api/export/{csv,json,graphml,gexf,html}`
- `GET /api/gephi/stream`, `POST /api/gephi/{test,push,clear}`
- `POST /api/discord/{test,status,sync-commands,command,webhook-test}`
- `POST /api/cluster/{lease,submit,wake,sleep,test}`

Disabled plugins return HTTP 403 for their endpoints. Lookup failures fall back to cached SQLite profiles and include a warning.

## Discord commands

With `plugin_discord` enabled, configure a webhook URL and/or bot token + channel ID. Commands can be sent as slash commands, chat messages in the configured channel, or through `/api/discord/command` / the UI console:

`/duo help`, `status`, `start [username]`, `resume`, `stop`, `depth <N|off>`, `profiles <N|off>`, `threads <1-128>`, `infinite <on|off>`, `skip <on|off>`, `mode <both|followers|following>`, `order <bfs|dfs|fifo|random>`, `periodic <on|off|seconds> [profiles]`, `loglevel <off|errors|milestones|normal|verbose>`, `user <username>`, `gephi`, `backfill`.

Use “Sync slash commands” to register the slash command definitions with Discord. Discord-sourced log lines are not re-forwarded, preventing loops.

## Gephi streaming

- **Pull:** paste `http://<this-host>:<port>/api/gephi/stream` into Gephi's Streaming → Client (JSON). It streams all DB nodes/edges, including user metadata and depths.
- **Push / live:** configure Gephi host/port/workspace and enable live push. During crawls, newly discovered profiles and edges are sent to Gephi's Master Server; “Push full DB snapshot” sends everything currently in SQLite.

## Cluster mode

- **Primary:** owns SQLite, queue/checkpoint and `/api/cluster/lease` + `/api/cluster/submit`. Leasing only hands out tasks while a crawl is active. Starting/stopping a crawl notifies configured workers.
- **Worker:** set `cluster_mode=worker` and `cluster_primary_url` to the primary (e.g. `http://100.x.y.z:8000`), optionally share `cluster_secret`. The worker starts in standby, leases batches, crawls concurrently and submits results. Use the Cluster tab to test the connection, wake or sleep the worker.

The protocol is plain HTTP + JSON so it works over Tailscale/LAN without extra infrastructure.

## Exports

- **CSV** — directed edge list (`source,target`)
- **JSON** — users + edges
- **GraphML / GEXF** — for Gephi, yEd, Cytoscape and similar tools
- **HTML map** — self-contained interactive force-directed viewer (node-limited for browser performance)

## Data layout

In the data directory:

- `duolingo_network.db` (configurable) — SQLite database in WAL mode; schema v2 resets stale incomplete social results
- `duolingo_crawler_settings.json` — persisted settings (including credentials; keep private)

## GitHub Actions

[`.github/workflows/docker-image.yml`](./.github/workflows/docker-image.yml) builds and pushes a multi-arch (`linux/amd64`, `linux/arm64`) image to GHCR on pushes to `main`/`master` or manual dispatch.

## Development

- Rust 1.88+ (edition 2021)
- Main crates: `axum`, `tokio`, `reqwest`, `rusqlite`, `serde`, `tokio-tungstenite`
- The web UI is embedded via `include_str!` from `static/index.html` (no Node build step)
- Tests: `cargo test` (Docker alternative: `docker run --rm -v "$PWD":/app -w /app rust:1.88-slim-bookworm bash -lc 'export PATH=/usr/local/cargo/bin:$PATH && cargo test'`)

## License

MIT (see [`python-example/LICENSE`](./python-example/LICENSE) for the original example's license context).
