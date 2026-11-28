# Twitch Pulse

A streaming data pipeline that tracks what the world is watching on Twitch.

Every 5 minutes it takes a snapshot of every live stream with 25+ viewers (often several
thousand streams), pushes each one through Kafka, loads it into a Postgres warehouse,
models it with dbt, and serves a dashboard showing which games are growing, which are
fading, and where a new streamer would find the least competition.

```mermaid
flowchart LR
    A[Twitch Helix API] -->|poll every 5 min| B[Producer<br/>Python]
    B -->|twitch.stream_snapshots<br/>twitch.poll_runs| C[(Redpanda<br/>Kafka API)]
    C --> D[Consumer<br/>Python]
    D -->|invalid messages| E[twitch.dead_letter]
    D -->|idempotent upsert| F[(Postgres<br/>raw schema)]
    F --> G[dbt<br/>staging → marts<br/>+ data tests]
    G --> H[Streamlit dashboard]
```

## What this project demonstrates

| Problem | How it's handled |
|---|---|
| **API rate limits** | The client reads Twitch's `Ratelimit-Remaining` / `Ratelimit-Reset` headers, slows down before hitting the limit, and waits out a 429 instead of failing. |
| **Flaky networks / expiring tokens** | Exponential backoff on 5xx and network errors; the OAuth token is refreshed before expiry and again on a 401. |
| **Duplicates from pagination** | Viewer counts change while paging, so a stream can appear on two pages. The client de-duplicates within a snapshot and reports how many it dropped. |
| **Exactly-once loading** | Producer uses Kafka idempotence (`acks=all`). Consumer commits offsets only *after* the Postgres transaction commits, and the raw tables' primary keys make replays no-ops. Crash at any point → restart → no loss, no duplicates. |
| **Bad data** | Every message is validated (schema version, types, timestamps with time zones, non-negative counts). Failures go to a dead-letter topic with the error and source offset in headers. |
| **Schema drift** | Messages carry a `schema_version`; the original API record is kept in a `jsonb` column so new fields can be backfilled later. |
| **Incremental transforms** | `fct_game_snapshots` is an incremental dbt model with a 1-hour lookback to absorb late-arriving data. |
| **Data quality & observability** | dbt tests for grain, nulls, and accepted values; a reconciliation test that fact totals match raw totals; source freshness checks; and a `poll_runs` audit trail comparing rows published vs rows loaded. |
| **CI** | GitHub Actions runs lint + unit tests, then spins up Postgres, loads sample data, and runs `dbt build`. |

## Data model

```
raw.stream_snapshots        one row per live stream per snapshot       (loaded by consumer)
raw.poll_runs               one row per poll + what the producer sent  (loaded by consumer)

staging.stg_stream_snapshots   cleaned, typed, "unknown" game filled in
staging.stg_poll_runs

marts.fct_game_snapshots    one row per game per snapshot (incremental)
marts.mart_game_hourly      avg / peak viewers and channels per game per hour
marts.fct_stream_sessions   one row per broadcast: main game, peak/avg viewers
marts.mart_pipeline_health  published vs loaded per poll (data-loss detector)
```

## Running it

### 1. Prerequisites
- [Docker Desktop](https://www.docker.com/products/docker-desktop/) (on Windows it needs WSL 2: run `wsl --install` in an admin PowerShell and restart)
- A Twitch developer app: go to <https://dev.twitch.tv/console/apps>, click **Register Your Application**, set the OAuth redirect URL to `http://localhost`, category **Analytics Tool**, client type **Confidential**. Copy the **Client ID** and generate a **Client Secret**.

### 2. Configure
```powershell
Copy-Item .env.example .env
```
Fill in `TWITCH_CLIENT_ID` and `TWITCH_CLIENT_SECRET` in `.env`.

### 3. Start everything
```powershell
docker compose up -d --build
```

| URL | What |
|---|---|
| <http://localhost:8501> | Dashboard |
| <http://localhost:8080> | Redpanda Console: browse topics and messages |
| `localhost:5432` | Postgres (user/password `twitch`) for any SQL client |

The first snapshot lands within seconds; the dashboard fills in after dbt's first run (up to 10 minutes). Follow along with:
```powershell
docker compose logs -f producer consumer transform
```

### Try it without Twitch credentials
Load 24 hours of synthetic data and run dbt once:
```powershell
docker compose up -d postgres dashboard
Get-Content warehouse/sample_data.sql | docker compose exec -T postgres psql -U twitch -d twitch
docker compose run --rm transform dbt build
```

### Stop / reset
```powershell
docker compose down        # stop, keep data
docker compose down -v     # stop and delete all data
```

## Development

```powershell
python -m venv .venv
.\.venv\Scripts\pip install -r ingestion/requirements-dev.txt
cd ingestion
..\.venv\Scripts\pytest -q
..\.venv\Scripts\ruff check .
```

The unit tests use in-memory fakes for Twitch, Kafka and Postgres, so they need no services running.

## Project layout

```
ingestion/      Python producer + consumer (one image, two commands) and unit tests
warehouse/      raw table DDL and synthetic sample data
transform/      dbt project: staging, marts, data tests
dashboard/      Streamlit app
.github/        CI
```

## Roadmap ideas
- **Orchestration:** replace the dbt loop with Dagster or Airflow (schedules, retries, lineage UI)
- **Data lake:** also write raw messages to Parquet in MinIO/S3, partitioned by date
- **Schema Registry:** move from JSON to Avro/Protobuf with Redpanda's schema registry
- **Enrichment:** join TFT patch dates (Riot API / Data Dragon) to see if patches move viewership
- **Alerting:** notify when a game's viewers spike above its usual range for that hour
- **Cloud:** deploy to a small VM or managed Kafka + BigQuery/Snowflake
