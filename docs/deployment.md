# Deployment

## Docker Stacks

Two Docker Compose stacks are provided for different deployment scenarios:

| Stack | Directory | Use Case |
|-------|-----------|----------|
| **Server Stack** | `deployments/server-stack/` | Full system: backend, listener, analytics, infra |
| **Edge Stack** | `deployments/edge-stack/` | Lightweight: Redis + listener for constrained devices |

### Server Stack Services

```bash
cd deployments/server-stack
docker compose up -d
```

| Service | Image | Container Name | Profile |
|---------|-------|----------------|---------|
| Redis 8 | `redis:8.10.0-alpine` | `sniper_edge_redis` | always |
| PostgreSQL 18 | `postgres:18-alpine` | `sniper_postgres` | optional local override |
| Prefect Server | `prefecthq/prefect:3.8.2.dev1-python3.12` | `sniper_prefect_server` | always |
| MLflow | `ghcr.io/mlflow/mlflow:v3.14.0` | `sniper_mlflow_server` | always |
| Prometheus | `prom/prometheus:v3.13.2` | `sniper_prometheus` | always |
| Grafana | `grafana/grafana:13.1.1` | `sniper_grafana` | always |
| Redis exporter | `oliver006/redis_exporter:v1.88.0-alpine` | `sniper_redis_exporter` | always |
| Postgres exporter | `quay.io/prometheuscommunity/postgres-exporter:v0.20.1` | `sniper_postgres_exporter` | always |
| Backend | custom build | `sniper_backend` | always |
| Skinport listener | custom build (listener image, `LISTENER_VENUE=skinport`) | `sniper_listener_skinport` | always |
| Waxpeer listener | custom build (listener image, `LISTENER_VENUE=waxpeer`) | `sniper_listener_waxpeer` | always |
| DMarket listener | custom build (listener image, `LISTENER_VENUE=dmarket`) | `sniper_listener_dmarket` | always |
| Baseline builder | custom build (analytics image) | `sniper_baseline_builder` | always |
| Analytics | custom build | `sniper_analytics` | manual (`docker compose run --rm analytics`) |

### Edge Stack Services

```bash
cd deployments/edge-stack
docker compose up -d
```

| Service | Container Name | Notes |
|---------|----------------|-------|
| Redis 8 | `sniper_edge_redis` | Loopback port 6380, `--save "" --appendonly no` (volatile RAM only) |
| Skinport listener | `sniper_listener_skinport` | Connects to a remote backend via `COMPUTE_NODE_IP` |
| Waxpeer listener | `sniper_listener_waxpeer` | Same image with `LISTENER_VENUE=waxpeer`; shares the edge Redis ([`waxpeer_feed.md`](waxpeer_feed.md)) |
| DMarket listener | `sniper_listener_dmarket` | Same image with `LISTENER_VENUE=dmarket`; needs the DMarket keys in `apps/listener/.env` ([`dmarket_api.md`](dmarket_api.md)) |

One listener process runs per venue, and each compose service is named `listener-<venue>`. Prometheus labels
their series `listener="skinport"`, `listener="waxpeer"` or `listener="dmarket"`, and the dashboard and alerts
split by that label.

The DMarket listener stops at startup without `DMARKET_PUBLIC_KEY` and `DMARKET_SECRET_KEY` in
`apps/listener/.env`, and reports unhealthy until a DMarket baseline build is loaded, so start
`baseline-builder-dmarket` first. It shares the account's 30 requests a second with that builder, 10 each.

Before #261 the only listener was the service `listener` (container `sniper_listener`). Compose does not
rename a container, so stop the old one yourself before the first `up`, with its full drain time, then let
Compose start the renamed services:

```bash
docker stop -t 120 sniper_listener && docker rm sniper_listener
docker compose up -d --build --remove-orphans
```

The edge stack is designed for constrained environments (Raspberry Pi, low-power VPS).
It contains only the hot-path services; the server node handles the cold path and infra.

## Runtime Hardening

Every service uses Docker's `json-file` logging driver with three 10 MiB rotated files. Long-running services expose functional healthchecks, and dependent services wait for `service_healthy` instead of merely waiting for a container process to start. Analytics is exempt from healthchecks because it is an intentional one-shot job.

Memory limits are hard caps, not reservations:

| Service | Limit |
|---------|-------|
| Redis, Prefect, MLflow, Analytics, optional PostgreSQL | 1 GiB each |
| Server Listener | 1 GiB |
| Edge Listener | 768 MiB |
| Prometheus, Grafana, Backend | 512 MiB each |
| Redis exporter, Postgres exporter | 128 MiB each |

Use `docker compose ps` to inspect health and `docker stats` to observe live resource use. Adjust limits through an explicit deployment override only after measuring the target host.

When upgrading an existing server stack from the former flat network, recreate containers so Docker assigns service aliases on every new network:

```bash
docker compose up -d --force-recreate --wait
```

This preserves named volumes. After confirming the new stack is healthy, the unused `server-stack_sniper_network` bridge from the previous configuration can be removed if it still exists and has no attached containers.

## Local Docker Compose Overrides

Do not edit the committed `docker-compose.yml` files for personal local settings. Each stack has a tracked example override you can copy to a local file that Git ignores:

```bash
cd deployments/server-stack
cp docker-compose.override.example.yml docker-compose.override.yml
```

Docker Compose automatically merges `docker-compose.yml` and `docker-compose.override.yml` when both files are in the same directory:

```bash
docker compose up -d
```

Use the same workflow for the edge stack:

```bash
cd deployments/edge-stack
cp docker-compose.override.example.yml docker-compose.override.yml
docker compose up -d
```

The edge-stack override requires `COMPUTE_NODE_IP` to be set in the shell
environment or `deployments/edge-stack/.env` (it is not read from the root
`.env`). Point it at the central backend, e.g. `COMPUTE_NODE_IP=192.168.1.20`.

The server override enables local PostgreSQL on `127.0.0.1:5432`, attaches it only to the data network, and points the relevant services at it. Override files are also suitable for local environment values or bind mounts while working on app code. To be explicit about the files Compose should use, run:

```bash
docker compose -f docker-compose.yml -f docker-compose.override.yml up -d
```

To ignore the local override and run only the committed base stack:

```bash
docker compose -f docker-compose.yml up -d
```

Stop containers without removing them:

```bash
docker compose stop
```

Stop and remove containers and networks:

```bash
docker compose down
```

Stop and remove containers, networks, and named volumes:

```bash
docker compose down -v
```

If you need a completely separate local stack, create a full Compose file such as `docker-compose.local.yml` and run it explicitly with `docker compose -f docker-compose.local.yml up -d`. A partial override file usually cannot run by itself because it depends on services defined in the base file.

## Running the Analytics Container (Periodic Jobs)

The Analytics container (`analytics`) is the cold-path evaluation and macro analysis system. It is configured with the `manual` profile to prevent it from running as a persistent daemon. Instead, it is designed to be executed periodically (typically daily) as scheduled batch jobs.

### Why Periodic Runs are Required

1. **Adversarial CFO Audits**: The LLM-powered CFO audits recent trades to ensure decision quality, logging the confidence scores and structured reasoning traces to MLflow.

### How to Run the Jobs

Ensure you are in the server-stack directory:
```bash
cd deployments/server-stack
```

#### 1. Live Baselines (always on)

The `baseline-builder` service starts with the stack. It checks when it starts and then every hour, and
builds from Skinport's sales history when the newest build is more than 20 hours old, so no cron job is
needed and a stack that was off for days catches up straight away. Apply the migrations first
(`make migrate`), since it writes to `baseline_builds` and `venue_baselines`.

To build right now, for example after changing the method:
```bash
docker compose run --rm analytics uv run python build_baselines.py --force
```

The `baseline-builder-dmarket` service does the same for DMarket (#339). It needs `DMARKET_PUBLIC_KEY` and
`DMARKET_SECRET_KEY` in `apps/analytics/.env`, and a Skinport build to take the item titles from. Each run
first copies every title's new sales into `venue_sales`, then builds from the stored sales, so its first run
reads 90 days of sales and takes a few hours at 10 requests a second. If it stops, the next run carries on
where it stopped. The details are in [`dmarket_api.md`](dmarket_api.md).

The listener loads the newest build when it starts and checks for a newer one every 15 minutes
(`BASELINE_REFRESH_SECONDS`). While it has no baselines, or the loaded build is older than
`BASELINE_MAX_AGE_HOURS` (48), it logs an error every minute, `listener_baselines_loaded` or
`listener_baseline_build_age_seconds` show it in Prometheus, its `/health` returns 503, and it approves
nothing: every anomaly is rejected with reason `stale_baseline` until a current build loads (#360). After a
few days off, prices have moved away from the old build, and ordinary listings would look cheap against it.

The Kaggle Steam history and its macro pipeline are retired: `historical_prices` was dropped and only the
frozen `item_macro_baselines` remain as CFO context. Read [`data_sources.md`](data_sources.md) for why
and for how to bring the history back.

#### 2. Daily CFO Performance Audit
This triggers the LLM agent to audit the bot's logged simulated trades against live floors and macro news to check trade quality.
```bash
docker compose run --rm analytics
```
*(By default, the container runs `uv run python evaluate_performance.py` as its entrypoint command).*

### Production Scheduling (Cron)

In a production environment, schedule these jobs to run once a day. For example, using system cron:

```text
# Run CFO performance evaluation at 01:00 every day
0 1 * * * cd /path/to/deployments/server-stack && docker compose run --rm analytics >> /var/log/sniper_cfo.log 2>&1

# Label Skinport listings whose 14-day outcome horizon has passed, at 02:00 every day (re-labels the last 3 matured days).
# The default version, v2, skips a listing when the feed was down for too much of its resale window (#368).
0 2 * * * cd /path/to/deployments/server-stack && docker compose run --rm analytics uv run python label_outcomes.py >> /var/log/sniper_labels.log 2>&1

# Label DMarket listings against DMarket's own sales; waits for the baseline builder's sales sync (docs/dmarket_api.md)
30 2 * * * cd /path/to/deployments/server-stack && docker compose run --rm analytics uv run python label_outcomes.py --venue dmarket --label-version v1-dmarket >> /var/log/sniper_labels.log 2>&1
```

## Environment Variables

Secrets are configured via `.env` files (not committed):

1. **Root `.env`** — global config (database, API keys, anomaly params)
2. **`apps/analytics/.env`** — overrides for the analytics app
3. **`apps/backend/.env`** — overrides for the backend app
4. **`apps/listener/.env`** — overrides for the listener app

Each app's Docker container uses `env_file:` to load the root `.env`, then applies
additional environment variables from the compose file for Docker-internal networking
(e.g. `COMPUTE_NODE_IP=backend`).

### Required Secrets

| Variable | Source |
|----------|--------|
| `DATABASE_URL` | Azure PostgreSQL connection string, or local postgres |
| `LLM_BASE_URL` | OpenAI-compatible Chat Completions base URL, including the provider's `/v1` path (e.g. `https://api.groq.com/openai/v1`) |
| `LLM_MODEL` | Primary model identifier (must support function/tool calling, e.g. `qwen/qwen3.8-27b`) |
| `LLM_API_KEY` | Bearer token for the endpoint; omit only with `LLM_ALLOW_NO_AUTH=true` for a local endpoint that permits unauthenticated access |
| `LLM_FALLBACK_MODELS` | Optional comma-separated fallback models used after quota exhaustion (e.g. `openai/gpt-oss-120b,openai/gpt-oss-20b,qwen/qwen3.6-27b`) |
| `LLM_REQUEST_TIMEOUT_SECONDS` | Optional request timeout, default `60` |
| `LLM_MAX_TOKENS` | Optional cap on tokens per response, default `8192`. A reasoning model's thinking counts toward it |
| `LLM_REASONING_EFFORT` | Optional reasoning effort, sent only when set. Accepted values depend on the model (e.g. `low`, `medium`, `high`) |
| `SKINPORT_CLIENT_ID` | [Skinport API](https://docs.skinport.com/) dashboard. Not used yet: the listener calls only public endpoints, without credentials (#275). Kept for the account API |
| `SKINPORT_CLIENT_SECRET` | [Skinport API](https://docs.skinport.com/) dashboard. Not used yet, as above |
| `WAXPEER_API_KEY` | https://waxpeer.com/profile/user. Sent with the Waxpeer feed connection (`apps/listener/.env`). The key can also buy items and move money, so keep the Waxpeer balance at zero |
| `REDIS_PASSWORD` | Strong password used for securing the Edge Redis cache service |
| `BACKEND_API_KEY` | Random shared secret of at least 32 characters; the same value is installed on the server and every edge node |
| `MLFLOW_BACKEND_STORE_URI` | PostgreSQL connection URL with psycopg2 driver schema for MLflow data storage |

Migrating from `GROQ_API_KEY`: set `LLM_BASE_URL="https://api.groq.com/openai/v1"`,
`LLM_MODEL` (e.g. `"qwen/qwen3.8-27b"` — the retired `qwen/qwen3-32b`,
`llama-3.3-70b-versatile`, and `llama-3.1-8b-instant` IDs no longer work on
free/developer tiers), `LLM_API_KEY` to your previous Groq key, and optionally
`LLM_FALLBACK_MODELS="openai/gpt-oss-120b,openai/gpt-oss-20b,qwen/qwen3.6-27b"`. The application
fails fast with migration instructions if the legacy variable is still present.

Generate a 256-bit backend key once per deployment, then place the same value in
the root `.env` on the server and every edge node. Do not send it over chat or
commit it:

```bash
openssl rand -hex 32
```

PowerShell equivalent:

```powershell
[Convert]::ToHexString([Security.Cryptography.RandomNumberGenerator]::GetBytes(32)).ToLower()
```

All `/api/v1/**` routes require the value in the `X-API-Key` header. `/health`,
`/metrics`, and the OpenAPI documentation remain unauthenticated for local
operations. The listener, replay command, and analytics clients add the header
automatically from `BACKEND_API_KEY`. Rotate the key by updating the server and
edge `.env` files together and recreating their containers.

### Configuration Variables

| Variable | Description | Default (Local Dev) |
|----------|-------------|---------------------|
| `CORS_ORIGINS` | Comma-separated list of allowed origins for CORS. Used to explicitly whitelist domains since credentials are enabled (wildcards are not permitted with credentials). | `http://localhost:3000,http://localhost:8080` |
| `LISTENER_BATCH_MAX_ATTEMPTS` | Maximum delivery attempts for retryable bulk-ingestion failures. | `5` |
| `LISTENER_BATCH_RETRY_BASE_SECONDS` | Initial exponential-backoff delay for batch retries. | `0.5` |
| `LISTENER_BATCH_RETRY_MAX_SECONDS` | Maximum exponential-backoff delay for batch retries. | `8` |
| `LISTENER_HEALTH_PORT` | Container-internal event-loop health endpoint port. | `9101` |
| `STUDENT_MODEL_VERSION` | Registered student model version the listener scores listings with in shadow mode (#236); unset turns shadow scoring off. The rules decide either way. | unset (`1` for `listener-skinport` in the server stack) |
| `STUDENT_MODEL_NAME` | Registered model name to fetch. | `brand-sniper-student` |
| `MLFLOW_TRACKING_URI` | Where the listener fetches the shadow model from. | `http://localhost:5000` (`http://mlflow-server:5000` in the server stack) |

### Bulk-ingestion recovery

The listener writes each outbound batch to the Edge Redis pending stream before
clearing its in-memory buffer. Each venue's listener has its own streams:
`listener:ingest:<venue>:pending`, `:dead-letter` and `:malformed`. Successful requests are removed from the stream;
permanent errors and exhausted retries are moved to a dead-letter stream. Pending
batches are rescheduled automatically when the listener starts.

To replay up to 100 dead-letter batches after correcting the underlying error:

```bash
cd apps/listener
uv run python replay_batches.py --limit 100 --venue skinport
```

The limit applies to attempted batches. The command exits non-zero if any
attempt fails, making it safe to use from operational automation. Malformed
stream records are isolated in the venue's `:malformed` stream so that one poison
record cannot block recovery of valid pending or dead-letter batches.

Each venue's listener has its own streams, because each recovers every pending
batch of its streams when it starts. Before #261 the Skinport listener used
`listener:ingest:pending`, `listener:ingest:dead-letter` and `listener:ingest:malformed`.
When it starts, and before it recovers anything, it moves whatever is left there to
its `listener:ingest:skinport:*` streams: renamed as is when the new stream does not
exist yet, otherwise entry by entry in transactions, so nothing is lost. It logs
`[BATCH FLUSH] Moved N batch stream entries` when it found any. The replay command
does the same before it reads Skinport dead letters.

Batch IDs make replays idempotent at the backend. Reusing an ID with different
content returns HTTP 409. The stream uses the existing volatile Edge Redis
configuration, so it protects against listener/backend restarts but not an Edge
Redis restart or host loss. Use persistent Redis if that durability boundary is
not acceptable for a deployment. Before a batch reaches the stream it waits in
listener memory for at most `LISTENER_FLUSH_INTERVAL_SECONDS` (10 s by default,
#252), so a hard kill of the listener loses at most that much of the feed
([`skinport_feed.md`](skinport_feed.md)).

### Price windows keyed by venue

Since #270 the edge Redis keeps one price window per venue and item, under `price_window:<venue>:<item>`.
Before that the key was `market:ticks:<item>`, and every window held Skinport prices. When the listener
starts, and before it reads any tick, it renames each old window to `price_window:skinport:<item>`, so a
deploy keeps the price history it had. If a window already exists under the new name, it is the newer one,
so the listener keeps it and deletes the old one. It logs `[WINDOWS] Moved N price windows` when it found
any, and later starts find none. Nothing has to be done by hand. If the edge Redis restarted as well, there
is nothing to move and the windows fill again from the next polls, as after any Redis restart.

The dedup cache lives in the listener's memory and starts empty on every start, as before. It holds up to
`DEDUP_CACHE_MAX_SIZE` items per venue (100,000). One tradable Skinport poll returns about 25,300 items, so
the old limit of 25,000 evicted items on every poll. If your `.env` still sets 25000, remove that line.
`listener_dedup_cache_evictions_total` counts the items a full cache pushed out, per venue. It should stay
at 0: an evicted item whose lowest ask never changes is scored again on its next poll. If it grows, raise
`DEDUP_CACHE_MAX_SIZE`.

### MLflow resource and credential settings

The repository uses synchronous MLflow tracking calls and does not use MLflow
job execution. The server stack therefore disables job execution, runs one web
worker, and enforces a 1 GiB memory limit. The server database URI is read from
`MLFLOW_BACKEND_STORE_URI`; it is not included in the process command line.
`MLFLOW_DATABASE_URL` remains a temporary entrypoint fallback for stale local
environment files and should be migrated.

Deployments that use MLflow online scoring or other server-managed jobs can opt
back in through a Compose override:

```yaml
services:
  mlflow-server:
    environment:
      MLFLOW_SERVER_ENABLE_JOB_EXECUTION: "true"
```

After deploying this change, rotate any MLflow database credential that was
previously visible in container process arguments, update the environment file,
and recreate the MLflow container.

## Database Migrations

The project uses **Alembic** with an async engine (`asyncpg`).

```bash
cd deployments

# Apply all pending migrations
uv run alembic upgrade head

# Generate a new migration
uv run alembic revision --autogenerate -m "description of change"
```

Apply migrations **before** starting a backend image that adds new tables. Backend startup runs
`SQLModel.metadata.create_all`. If that creates a new table first, the migration that creates the same table
then fails.

The same goes for new columns. `create_all` never adds a column to an existing table, so a backend that
writes `simulated_trades.venue` (#261) fails every paper trade until migration `a7d3e5c19b62` has run. That
migration marks every earlier trade as bought on Skinport.

Migration `b1e6f0a8c4d3` renames every venue column to `venue`: `live_market_ticks.marketplace_source` and
the `source` columns of `feed_events`, `listing_outcomes` and `ingestion_batches`. It is a rename only, instant
even on the tick table. Old and new code cannot share the database across it, so deploy it in this order: stop
both listeners with their full grace time (their batches wait in Redis), stop the backend, run the migration,
then start the new images. The new backend still accepts batches that name the venue `source`, so batches a
listener stored before the upgrade are delivered as before.

Migration `d064786e47a8` (#271) makes the database record each paper trade once: one row per venue and
listing ID, and for REST snapshot buys, which name no listing, one row per venue, item and price per UTC day.
Before it creates those unique indexes it deletes the repeated rows, keeping the first buy of each purchase,
and logs how many it removed. The downgrade drops the indexes but cannot bring those rows back. From this
release the trade endpoint answers a repeat with `200` and `ALREADY_RECORDED`. An older listener counts that
answer as a rejection, so update the backend and both listeners together.

Migration `7c4e2a9f1b38` (#234) adds `label_versions`, which stores the config of each label version, makes
`listing_outcomes.label_version` a foreign key to it, and adds the index on (`label_version`,
`label_available_at`) that training reads through. It registers `v1` with the config every existing label was
written with, after checking each row's horizon, neutral rule, minimum margin and seller fee against it. If a row
contradicts that config, or a version other than `v1` exists, it stops and changes nothing. Run it before the
new backend image starts, because `create_all` would otherwise create an empty `label_versions` first, and
before the next labeler run, which needs the table.

Migration `9b3d6f2e8a41` (#18) adds `trade_alerts`, one row for each attempt to send a trade alert on a channel.
Run it before the new backend image starts. A listener with alerts configured posts every attempt to
`/api/v1/ingest/alert`, and an older backend answers that with 404, so update the backend before the listeners.
The listener only logs and counts a failed record; the alerts themselves are still sent.

Migration `a4d8e2f6c913` (#256) adds `live_market_ticks.observed_at`, the edge receive time to the millisecond,
and a partial index on (`venue`, `event_type`, `observed_at`) for listing rows, built concurrently so ingest
keeps running. The outcome labeler, the scorecard and the CFO calibration read listing events through that
column, so roll it out in this order before their next run:

1. `make migrate`.
2. Rebuild the backend, so it writes `observed_at` from the `observed_at_ms` the new listeners send.
3. Rebuild both listeners.
4. From `apps/analytics`, `uv run python backfill_observed_at.py`. It fills the Skinport listing rows that have
   no `observed_at` from their raw feed events, including batches an older listener delivered during the
   rollout. It touches only empty rows, so running it twice is safe, and it logs how many rows are still empty.

The backend still accepts batches without `observed_at_ms` (an older listener, or a batch it left in Redis) and
leaves the column empty for them.

## Data Retention

| Table | Policy | Status |
|---|---|---|
| `feed_events` (raw Skinport feed payloads, #232, and grouped Waxpeer payloads, #261) | Keep 90 days in PostgreSQL. Export older rows month by month to compressed JSONL/Parquet in object storage, verify the export, and only then delete them (batched, on the `received_at` index) | **Manual. No job exists yet.** Capture started 2026-09-24, so the first export is due by **2026-12-23** |
| `live_market_ticks` | No expiry during Milestone 5 (training and label corpus). Since #272 the listener stores a REST snapshot only when it used it: a changed price, or an unchanged one that entered the price window. Rows already stored are kept | - |

`feed_events` grows by about 20 to 125 MB per day from Skinport, plus an estimated 50 to 120 MB from Waxpeer
([`waxpeer_feed.md`](waxpeer_feed.md#volume)). Check it with
`SELECT pg_size_pretty(pg_total_relation_size('feed_events'));`. Never delete raw events without a verified
export: they are the only way to re-parse fields the listener does not extract today. Sizing and rationale are
in [`skinport_feed.md`](skinport_feed.md#retention-policy).

## Building Custom Images

Images are built automatically by `docker compose up` when the Dockerfile changes.
To rebuild explicitly:

```bash
cd deployments/server-stack

# Single service
docker compose build backend

# All custom services
docker compose build backend listener analytics
```

## Container Networking

The server stack separates service tiers across three bridge networks:

| Service | `data` | `application` | `observability` |
|---------|:------:|:-------------:|:---------------:|
| Redis | yes | | |
| Prefect | | yes | |
| MLflow | yes | yes | |
| Prometheus | | | yes |
| Grafana | | | yes |
| Redis exporter | yes | | yes |
| Postgres exporter | | | yes |
| Backend | yes | yes | yes |
| Listener | yes | yes | yes |
| Analytics | yes | yes | |
| Optional PostgreSQL | yes | | |

The `data` network is internal. The `application` network permits required outbound access, while the separate `observability` bridge permits loopback-only host access to Grafana and Prometheus. Services continue to resolve one another by Compose service name, for example `redis:6379`, `backend:8080`, `prefect-server:4200`, and `mlflow-server:5000`.

The edge stack intentionally retains one bridge network because it contains only Redis and the listener.

### Host-published ports

- Backend `8080` remains externally bound so authenticated remote edge nodes can ingest into it.
- Grafana `3000`, Prefect `4200`, MLflow `5000`, and Prometheus `9090` bind to `127.0.0.1`.
- Server Redis, Redis exporter and Postgres exporter are container-internal and have no host-published ports.
- Edge Redis binds to `127.0.0.1:6380`.
- Optional local PostgreSQL binds to `127.0.0.1:5432`.

Use an authenticated reverse proxy, VPN, or SSH tunnel when an administrative UI must be accessed remotely. Do not republish Redis or Redis exporter on an untrusted interface.

## Monitoring

- **Prometheus** — `http://localhost:9090` — scrapes backend, listener, Redis exporter and Postgres exporter metrics
- **Grafana** — `http://localhost:3000` — pre-built dashboards (using credentials in `.env`)
- **MLflow** — `http://localhost:5000` — model registry, CFO audit traces
- **Prefect** — `http://localhost:4200` — pipeline runs and task logs

Grafana has three dashboards, and each lists the others under Other dashboards.

Grafana opens on the Overview. It tells me in one screen whether everything is up and working: services, feeds,
firing alerts, batches waiting or dead lettered, the oldest baseline and the time until the database is full,
then one row per venue with its tick rate, flagged, approved and paper traded anomalies, DRE p95, reconnects and
baseline age. Each venue keeps the same color on every chart.

Clicking a venue opens the Venue page, which shows one venue at a time: what happened to its ticks, every DRE
decision with its reason, latency, batches to the backend, queues, the feed and its recording filter, DMarket
polling and student shadow scoring.

Clicking the services or database tile opens the Database and Infrastructure page: PostgreSQL storage and
activity, the edge Redis, the state of each service Prometheus scrapes and backend errors by route.

The dashboards live as JSON in `config/grafana/dashboards`, and Grafana reloads a changed file within about
10 seconds. They are provisioned, so an edit made in the Grafana UI cannot be saved; I change the JSON instead.
Removing a file does not remove its dashboard, because `dashboard.yml` sets `disableDeletion`, so after
removing one I delete it once with `DELETE /api/dashboards/uid/<uid>`.

### Database monitoring

The Postgres exporter feeds the Database and Infrastructure page in Grafana: storage used against the plan,
growth per day and time until full, the largest and fastest growing tables, connections, cache hit ratio,
transactions, the longest open transaction, deadlocks and dead rows. It works with any PostgreSQL the apps
use. It connects with `DATABASE_URL` and drops the `+asyncpg` driver suffix, so moving the database to
another host needs no change here.

PostgreSQL cannot see how big the disk under a hosted database is, so I set the plan's storage size by hand
in `config/prometheus/database_storage.yml` (32 GiB for the Azure B1ms plan). When the plan or host changes,
I change that number and run `docker restart sniper_prometheus`. Used storage counts every database on the
server plus the WAL; the provider also counts its own logs, so its figure reads a little higher. Alerts fire at
80% and 90% of the limit, and when the growth of the last 12 hours would fill it within a week.

The exporter reuses the app's database user by default. To give it a read only user instead, I create one and
set `POSTGRES_EXPORTER_DSN` in the root `.env` (on Azure, `pg_monitor` can be granted by the admin user):

```sql
CREATE ROLE sniper_monitor WITH LOGIN PASSWORD 'choose-a-password';
GRANT pg_monitor TO sniper_monitor;
```

```bash
POSTGRES_EXPORTER_DSN="postgresql://sniper_monitor:choose-a-password@host:5432/brand_sniper?sslmode=require"
```

Every scrape runs a few dozen queries, so Prometheus scrapes the exporter once a minute instead of every 5
seconds. Graphs have gaps while the PC running the server stack is off.

## Production Considerations

- Configure Grafana admin credentials via `GF_SECURITY_ADMIN_USER` and `GF_SECURITY_ADMIN_PASSWORD` in `.env`
- Put externally reachable HTTP services behind TLS or a private VPN. The API key authenticates requests but does not encrypt them; administrative ports are loopback-only by default
- Use a managed PostgreSQL (Azure, RDS) instead of the local postgres service
- Set `MLFLOW_TRACKING_URI` and `PREFECT_API_URL` to reachable endpoints
- Configure Prometheus retention and alerting rules for production uptime
