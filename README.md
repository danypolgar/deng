# Polymarket Calibration Pipeline

[![CI](https://github.com/danypolgar/deng/actions/workflows/ci.yml/badge.svg)](https://github.com/danypolgar/deng/actions/workflows/ci.yml)

**DENG HS26 · Team 04 · Yazdan Musa & Dániel Polgár**

An end-to-end batch data pipeline that ingests resolved Polymarket prediction markets and their price history and builds curated tables for **calibration research**. Kestra runs the pipeline daily. The API responses go straight into a **GCS data lake**, and **BigQuery** builds the curated tables from the lake. Terraform provisions the GCP resources. A local stack (Docker Compose, Kestra, PostgreSQL) runs the same code for development and tests (`STORAGE_BACKEND=postgres`).

**Reviewers:** for the **production (cloud) pipeline**, do [7.1–7.2](#71-prerequisites) and then [7.3 Run the production pipeline on Google Cloud](#73-run-the-production-pipeline-on-google-cloud). It needs Docker, Terraform, the gcloud CLI and a GCP project with billing. The local pipeline ([7.4](#74-run-the-local-pipeline-development)) needs only Docker.

**Contents:** [1. Use case](#1-problem-and-use-case) · [2. Data source](#2-data-source) · [3. Scope](#3-scope) · [4. Architecture v1.0](#4-architecture-v10-final) · [5. Evolution](#5-evolution-from-architecture-v01) · [6. Data model](#6-data-model) ([results](#results-backfill-of-2026-12-09)) · [7. Setup and verification](#7-setup-and-verification) · [8. Repository](#8-repository-structure) · [9. Limitations](#9-known-limitations)

The original plan (v0.1), the midterm architecture (v0.2), the project plan and the anticipated challenges are archived unchanged in [`docs/archive/`](docs/archive/README.md).

---

## 1. Problem and use case

**Question:** When a prediction market prices an event at x%, does that event actually happen about x% of the time?

In a perfectly calibrated market, events priced at x% happen x% of the time. Deviations show *where* markets are biased. We measure this in 10% price buckets and look for:

- **favourite-longshot bias:** unlikely outcomes are overpriced
- **category effects:** politics vs. crypto vs. economics
- **horizon effects:** 30 days vs. 1 day before the market's end

**End user:** An analyst or researcher studying prediction-market efficiency and bias.

**Data product:**
1. **`fct_market_snapshot`**: one row per resolved market per horizon (30, 7 and 1 days before its `decision_time`: the scheduled end or the close, whichever comes first). It holds the implied probability at that point and the actual outcome. This is the core table for calibration analysis and optional ML modelling (predicting resolution).
2. **`mart_calibration_summary`**: calibration by probability bucket × category × horizon (market count, mean implied probability, observed frequency, Brier score).
3. Supporting dimension and fact tables (see [Data model](#6-data-model)).

**Example analyst questions**
- Are politics markets better calibrated than crypto markets?
- Does calibration improve as close approaches (30d → 7d → 1d)?
- Are low-probability outcomes (< 10%) systematically overpriced?
- Is calibration better for high-volume markets?

---

## 2. Data source

| Property | Details |
|---|---|
| **Provider** | [Polymarket](https://polymarket.com), a blockchain-based prediction market |
| **Access** | Public REST APIs. No authentication or API key is required. |
| **Gamma API** | `https://gamma-api.polymarket.com`: market and event metadata, categories/tags, volume, dates, resolution status and final outcome prices (`/markets`, `/events`) |
| **CLOB API** | `https://clob.polymarket.com`: historical price series per outcome token (`/prices-history?market=<token_id>&interval=max&fidelity=1440`) |
| **Format** | JSON. Some fields (`outcomes`, `outcomePrices`, `clobTokenIds`) are JSON-encoded strings inside JSON. |
| **Update frequency** | Markets resolve continuously. We only need **closed** markets, so a **daily** batch is sufficient. |
| **Volume (measured)** | One 30-day backfill (2026-12-09): **8,727 closed markets** (≈ 290/day, after the API pre-filter on volume and start date), **939 in scope**, **104,016 daily price points** (≈ 111/market), **2,799 snapshot rows**, **~83 MB** in the GCS lake. 12 months would be roughly 100k markets and 1.2M price points, which is still small. |
| **Licence / terms** | Public data. We respect rate limits and do not redistribute raw dumps in this repo. |

### Example records

Gamma `/markets` (trimmed):
```json
{
  "id": "253591",
  "question": "Will Donald Trump win the 2024 US Presidential Election?",
  "conditionId": "0xdd22...0917",
  "startDate": "2024-01-04T22:58:00Z",
  "endDate": "2024-11-05T12:00:00Z",
  "closedTime": "2024-11-06 15:17:41+00",
  "closed": true,
  "outcomes": "[\"Yes\", \"No\"]",
  "outcomePrices": "[\"1\", \"0\"]",
  "volumeNum": 1531479284.50,
  "clobTokenIds": "[\"2174...6455\", \"4833...5732\"]",
  "umaResolutionStatus": "resolved",
  "events": [{ "id": "903193", "slug": "presidential-election-winner-2024", "...": "..." }]
}
```

CLOB `/prices-history`:
```json
{ "history": [ { "t": 1704412803, "p": 0.5 }, { "t": 1704499202, "p": 0.405 } ] }
```

### Data-quality risks

| Risk | Mitigation |
|---|---|
| Nested JSON-encoded string fields | Parse explicitly in staging. Only the exact values `["Yes", "No"]` (outcomes) and `["1", "0"]` / `["0", "1"]` (prices) count as a binary, cleanly resolved market |
| Ambiguous or disputed resolutions (e.g. 50/50 payouts, `umaResolutionStatus` ≠ `resolved`) | Keep only markets with a clean 0/1 outcome and flag the rest |
| Missing or sparse price history (illiquid markets) | Minimum-volume filter. The snapshot uses the last known price strictly before the horizon, with a max staleness threshold of 3 days. |
| `endDate` ≠ actual `closedTime` (early resolution, or a close weeks after the event) | Horizons relative to `decision_time` = the earlier of `endDate` and `closedTime`; both timestamps are kept |
| Inconsistent categories/tags | Map tags to a small controlled category set (politics, crypto, economics); markets with none of these tags are excluded |
| Multi-outcome events (neg-risk groups) | Treat each binary Yes/No market as its own row and keep `event_id` for grouping |
| Price-history API quirks (e.g. explicit `startTs`/`endTs` windows can return empty results) | Use `interval=max` with daily fidelity and filter the time range downstream |
| API rate limits and transient errors | Retries with exponential backoff, request throttling (`REQUEST_INTERVAL_SECONDS`, default 0.05 s: measured ~13 req/s on CLOB without errors; Polymarket documents 15,000 requests per 10 s) and idempotent writes |
| Gamma offset paging is capped at ~2,000 rows; the keyset endpoint answers HTTP 500 when a query runs longer than ~2 s, so newest-first paging cannot reach back the full 30 days (found during implementation) | Page with `/markets/keyset` (cursor, page size 100) and retry 5xx. Read the part of the window the paging cannot reach in 7-day `endDate` slices (see [Known limitations](#9-known-limitations)) |
| Requests without a `User-Agent` header get HTTP 403 from Cloudflare | The HTTP client always sends a `User-Agent` |

---

## 3. Scope

- **Markets:** closed, binary (Yes/No) markets
- **Time window:** markets closed in the **last 30 days** (initial backfill, configurable via `LOOKBACK_DAYS`), then **daily** incremental loads. Kept short so that a reviewer can reproduce the backfill in a few minutes.
- **Filters:** above a minimum volume (**$10k**, `min_volume_usd` in [`config.py`](ingestion/polymarket_pipeline/config.py)) and open for **≥ 30 days before its `decision_time`** (so every horizon can exist)
- **Categories:** only **politics, crypto, economics**, assigned from the market's tags (`staging.tag_category`). Markets with none of these tags (e.g. AI/tech, culture, weather) are excluded as `out_of_scope_category`. **Sports are excluded** explicitly (very high count, short-lived markets).
- **Horizons:** 30, 7 and 1 days before `decision_time` = the scheduled end (`endDate`) or the close (`closedTime`), whichever comes first. The close alone is often weeks after the event.

---

## 4. Architecture v1.0 (final)

```mermaid
flowchart LR
  subgraph SRC[Polymarket public APIs]
    gamma[Gamma API<br/>/markets/keyset]
    clob[CLOB API<br/>/prices-history]
  end
  subgraph DC[Docker Compose · deng-pipeline image]
    subgraph K[Kestra flow polymarket_pipeline_gcp<br/>daily 02:00 UTC · retries · backfill inputs · concurrency 1]
      t1[ingest_markets] --> t2[ingest_prices] --> t3[transform] --> t4[dq_check]
    end
    pg[(PostgreSQL<br/>local dev path<br/>flow polymarket_pipeline)]
  end
  subgraph GCP[Google Cloud · provisioned by Terraform · SA deng-pipeline, impersonated]
    gcs[(GCS data lake<br/>raw/markets/ingest_date=…<br/>raw/price_history/ingest_date=…)]
    subgraph BQ[BigQuery europe-west6]
      raw[(raw<br/>external tables over GCS<br/>ingestion_log)]
      stg[(staging<br/>stg_* views · build_* views<br/>candidate_* tables)]
      marts[(marts<br/>dim_market · fct_market_snapshot<br/>fct_price_daily · mart_calibration_summary)]
    end
  end
  analyst([Analyst<br/>calibration / ML])
  gamma --> t1
  clob --> t2
  t1 -->|NDJSON, no local copy| gcs
  t2 -->|JSON, no local copy| gcs
  gcs --> raw --> stg
  stg --> marts
  t3 -->|write · audit · publish in 1 transaction| marts
  t4 -.->|checks| marts
  marts --> analyst
  K -.->|STORAGE_BACKEND=postgres| pg
```

Source: [`docs/architecture-v1.0.mmd`](docs/architecture-v1.0.mmd). GitHub renders the diagram from the Mermaid source. How it evolved from v0.1: [section 5](#5-evolution-from-architecture-v01).

**Production path.** The Kestra flow `polymarket_pipeline_gcp` runs the same four CLI commands as the local flow, in the same image. The only difference is `STORAGE_BACKEND=gcp`. Every task container gets the GCP credentials file mounted read-only:

1. `ingest_markets` pages through Gamma and writes **one NDJSON object per run** to `gs://<bucket>/raw/markets/ingest_date=YYYY-MM-DD/<run id>__<write time>.jsonl` (run id = Kestra execution id). Each line holds `market_id`, `closed_time`, `run_id`, `ingested_at` and the unchanged API record as JSON text.
2. `ingest_prices` writes **one object per market and run** to `gs://<bucket>/raw/price_history/ingest_date=…/<market_id>__<run id>__<write time>.json`.
3. `transform` runs in BigQuery. It **writes** each curated table as a candidate (`staging.candidate_*`) from its build view (`staging.build_*`) and **audits** the candidates with the data-quality checks. If every error-level check passes, it **publishes** all three tables to `marts` in **one multi-statement transaction**. Otherwise `marts` is not touched, the candidates stay in `staging` for inspection, and the task fails.
4. `dq_check` runs the same checks on the published tables (`marts.dq_results`).

The API responses go from the task container straight to GCS, with no local file in between. The pipeline still needs the API (Gamma, CLOB) and GCP to be reachable.

**Local development path.** The flow `polymarket_pipeline` runs the same image and the same four commands with `STORAGE_BACKEND=postgres`. The raw data goes into PostgreSQL (`raw` schema, JSONB), and `transform` rebuilds `fct_market_snapshot` and the calibration summary. It has no schedule. It is used for development without cloud costs and by the SQL integration tests.

Every Kestra task starts a container from the same image, `deng-pipeline:latest` (Kestra **Docker task runner**), and runs one CLI command: `python -m polymarket_pipeline <ingest-markets|ingest-prices|transform|dq-check>`. The same commands can be run by hand with `docker compose run`, which makes each step testable without the orchestrator.

### Technology choices

| Layer | Production | Local development and tests |
|---|---|---|
| Ingestion | Python (`requests`), one CLI for every step | the same |
| Data lake | Google Cloud Storage (append-only JSON) | – |
| Warehouse | BigQuery (`raw`, `staging`, `marts`) | PostgreSQL (same schemas) |
| Transformation | SQL in BigQuery, write-audit-publish | SQL in PostgreSQL, one transaction |
| Orchestration | Kestra flow `polymarket_pipeline_gcp` (daily) | Kestra flow `polymarket_pipeline` (manual) |
| Infrastructure | Terraform (bucket, datasets, service account, IAM) | Docker Compose |
| Credentials | impersonated service account, no key file | `.env` (git-ignored) |

### Ingestion design

| Concern | Implementation |
|---|---|
| **Modularity** | `http_client.py` (throttling, retries), `doh.py` (DNS-over-HTTPS for the API hosts), `gamma.py` (markets), `clob.py` (prices), `store.py` (storage interface), `db.py` (PostgreSQL), `gcp.py` (GCS + BigQuery), `cli.py` (commands, the same for both backends) |
| **Full vs. incremental** | Incremental by default. The first run has no watermark and therefore backfills `LOOKBACK_DAYS`. Only runs with an empty `window_start` set the watermark: until one of them succeeds, every incremental run backfills `LOOKBACK_DAYS` again. After that, an incremental run always continues at the watermark, however long ago it is, so a long pause leaves no gap. Closed markets do not change, so a full reload is never needed. |
| **Load window** | `ingest-markets` loads markets with `window_start ≤ closedTime < window_end`, paging newest-first by `closedTime` and stopping at the first page older than the window. If Gamma's query timeout stops the paging before `window_start`, the rest of the window is read in 7-day `endDate` slices and deduplicated by `market_id`. |
| **Idempotency** | GCP: every write is a new lake object, and staging keeps the latest record per market (for prices: the latest non-empty one). PostgreSQL: `raw.markets` upserts on `market_id`, `raw.price_history` keeps one row per market. In both, the marts are rebuilt from staging, so running the same window twice gives the same curated tables. |
| **Price step** | Without a window: fetches every in-scope market that has **no price history yet**, plus markets whose history came back **empty** (up to 3 attempts, counted as `fetch_attempts`). This is self-healing: a market that failed is retried by the next run. With a window: refetches all in-scope markets closed in that window. |
| **Failure behaviour** | HTTP 429/5xx: retries with exponential backoff inside the client (prices: up to 6, markets: up to 3, because a Gamma timeout is not transient and the `endDate` fallback takes over). One failing market is logged and skipped (`status = partial`); the task fails only if every market failed. Kestra retries the API tasks up to 3 times (exponential, 30 s → 5 min). `transform` and `dq_check` are not retried: a failed data-quality check is a data problem. **Incomplete answers:** if the `closedTime` listing ends (HTTP 200, no next cursor) before it reaches a market older than the window start, it is treated as truncated and the `endDate` fallback reads the rest of the window. An empty price history (CLOB answers HTTP 200 with no points) never replaces a non-empty one. |
| **Concurrency** | Kestra `concurrency.limit: 1` (queue): a long backfill and a scheduled run never write at the same time. |
| **Observability** | Every step writes a row to `raw.ingestion_log` (run id = Kestra execution id, window, fetched / loaded / failed counts). |

### Transformations and why they are needed

The production SQL is in [`transformations/sql/bigquery/`](transformations/sql/bigquery/), one file per layer. The local PostgreSQL SQL in [`transformations/sql/`](transformations/sql/) applies the same rules to the snapshot and the summary (see [Data model](#6-data-model)).

1. **`staging.stg_markets` (view)**: keeps the latest lake record per market, parses the JSON-encoded string fields (`outcomes`, `outcomePrices`, `clobTokenIds`), types the timestamps, derives `outcome` (1 = Yes, 0 = No, null = not a clean resolution), maps free-form tags to the controlled categories through `staging.tag_category` (priority crypto > economics > politics; no matching tag = `other`), computes `decision_time` (the earlier of the scheduled end and the close) and applies the scope rules from section 3. Each excluded market gets an `exclusion_reason` (`not_binary_yes_no`, `sports`, `out_of_scope_category`, `unclean_resolution`, `low_volume`, `open_less_than_30_days`, …).
2. **`staging.stg_price_fetches` and `staging.stg_price_history` (views)**: the latest non-empty CLOB fetch per market with its number of fetches (drives the retry of empty histories), then one row per market × price point.
3. **`marts.fct_market_snapshot` (table)**: the core transformation for the use case. Calibration compares the **implied probability at a fixed time before the market's end** with the **outcome**, but every market has its own irregular price series. The snapshot aligns all markets to the same three horizons (30 / 7 / 1 days before `decision_time`, the earlier of the scheduled end and the close) and takes the **last price strictly before the horizon** (no look-ahead). `decision_time` matters: `closedTime` alone is often weeks after the event, when the price already shows the result. Prices more than 3 days older than the horizon count as missing (illiquid market), and that market × horizon row is left out. The prob bucket (10% steps) and the squared error are precomputed for the summary.
4. **`marts.dim_market` and `marts.fct_price_daily` (tables)**: the in-scope markets with their attributes and resolved outcome, and one daily Yes price per market for price trajectories and ML features beyond the three fixed horizons.
5. **`marts.mart_calibration_summary` (view)**: market count, mean implied probability, observed frequency, calibration gap and Brier score per category × horizon × bucket, plus pooled `category = 'all'` rows. It directly answers the analyst questions in section 1.
6. **Data-quality gate (write-audit-publish)**: the curated tables are published only if every `error` check passes (see *Production path*, step 3). If one fails, the analyst keeps the last good marts, `raw.ingestion_log` gets a `failed` transform row with the failing checks, and the execution stops. Locally, the rebuild and the checks run in one PostgreSQL transaction, which is rolled back instead. `dq_check` then reports all checks (`PASS` / `WARN`) on the published marts.

### Data-quality checks

17 checks in [BigQuery](transformations/sql/bigquery/40_dq_checks.sql); the local [PostgreSQL](transformations/sql/40_dq_checks.sql) path has 12 (it does not build `dim_market` and `fct_price_daily`). The volume and freshness checks exist in both. The `error` checks block publishing; the `warn` checks are only reported.

| Kind | Checks | Severity |
|---|---|---|
| Correctness | grain unique, probability in [0, 1], outcome 0/1, no look-ahead, allowed horizons, every snapshot market in `dim_market`, single settings row | error |
| **Volume** | `snapshot_row_count_drop_over_20pct`: the rebuilt snapshot has more than 20 % fewer rows than the last successful publish (from `raw.ingestion_log`). The marts are rebuilt from the whole append-only lake, so they should only grow. A sharp drop means lost input or broken parsing, and must not overwrite the good marts. | error |
| **Freshness** | `freshness_newest_market_older_than_48h`: the newest closed market is older than 48 h (`failing_rows` = its age in hours). With the daily schedule this means the schedule or the ingestion stopped. The data is still correct, so it does not block publishing. | warn |
| Completeness | in-scope markets without a price history, with an empty one, or without any snapshot | warn |

### Work that is repeated on purpose

- **`dq_check` repeats the checks of `transform`.** In the flow it finds nothing new: the published tables are an exact copy of the candidates checked a second earlier, and the volume check compares the publish with itself. It stays because it verifies the result of the publish step, records its own row in `raw.ingestion_log`, and is the command for an audit at any other time (`python -m polymarket_pipeline dq-check`, e.g. after a manual change to `marts`). Cost: ~5 s.
- **Every step runs the schema setup (`ensure_schema`) first**: `ingest_markets`, `ingest_prices` and `transform`, ~13 s each in BigQuery. This makes each step runnable on its own (a manual `docker compose run` needs no prior `init-db`) and keeps `staging.scope_settings` equal to the thresholds in `config.py`. All statements are idempotent (`IF NOT EXISTS`, `CREATE OR REPLACE`).
- **Cost guard:** every BigQuery job runs with `maximum_bytes_billed` = 10 GiB (`BQ_MAX_BYTES_BILLED`, [`config.py`](ingestion/polymarket_pipeline/config.py)). BigQuery refuses, and does not bill, a query above it. Today a query reads at most ~83 MB.

### Docker setup

| Practice | Implementation | Why |
|---|---|---|
| Reproducible images | Base images pinned by digest (multi-arch: arm64 and amd64). Python dependencies installed from `requirements.lock` with exact versions and `--no-deps`, checked with `pip check`. | Every reviewer and CI run gets the same bits. A new upstream release cannot break the build. |
| Small runtime image | Multi-stage build: dependencies go into a venv in a `build` stage; only the venv, code and SQL are copied into `runtime`. The venv has no pip. | Fewer packages, less to patch, ~310 MB (most of it the Google Cloud client libraries). |
| Separate test image | `test` stage = runtime + pytest + tests, started with `docker compose run --rm test`. | Production image contains no test code or test tools. |
| No root | Runtime runs as fixed uid/gid `10001`. Code and SQL are owned by root and read-only for that user. | A bug in the pipeline cannot change its own code. |
| Hardened one-shot containers | `read_only: true`, `tmpfs: /tmp`, `cap_drop: [ALL]`, `no-new-privileges` for `pipeline` and `test`. | The pipeline only needs the network, the database or GCP. |
| Least-privilege config | The local pipeline containers receive only the 5 database settings and `DOH_URL`. `pipeline-gcp` and the GCP Kestra tasks receive only the GCP settings, `DOH_URL` and the read-only credentials file. No container gets the whole `.env` (no Kestra passwords). | Each container sees only the secrets it needs. |
| Network isolation | `kestra-postgres` is on an internal network that only Kestra can reach. | Task containers cannot read or change Kestra's metadata DB. |
| Ports on localhost only | `127.0.0.1:8080` and `127.0.0.1:5433`. | Kestra and PostgreSQL are not reachable from other computers on the network. |
| Health checks and startup order | PostgreSQL: `pg_isready`. Kestra: `/health` on its management port. `depends_on` waits for healthy DBs and a successful `init-db`. | `docker compose ps` shows `healthy` when the stack is ready. Nothing starts against a DB that is not up. |
| Clear errors | Required `.env` values use `${VAR:?message}`. | Without `.env`, Compose stops with `set PG_DATABASE in .env (cp .env.example .env)` instead of starting with empty passwords. |
| Small build context | `.dockerignore` is an allowlist. | `.git`, `.env`, docs and data never go into the build. |
| Operations | Log rotation (10 MB × 3), `restart: unless-stopped` for long-running services, graceful stop periods. | Logs cannot fill the disk; the stack survives a Docker restart. |
| Checked in CI | hadolint on the Dockerfile, `docker compose config`, image build, and the full test suite inside the compose stack. | A broken Docker setup fails the build before a reviewer sees it. |

### Infrastructure (Terraform)

[`terraform/`](terraform/) provisions everything the pipeline needs. It does not create tables: the pipeline creates those (`init-db`) next to the SQL that uses them.

| Resource | Settings | Why |
|---|---|---|
| APIs | storage, bigquery, iam, iamcredentials | Needed for the resources below and for impersonation |
| `google_storage_bucket.lake` | `europe-west6`, uniform bucket-level access, public access prevention **enforced**, versioning with deletion of noncurrent versions after 7 days, `force_destroy = false` | A private lake. An accidental overwrite can be undone for 7 days, and `terraform destroy` cannot silently delete data. |
| `google_bigquery_dataset` × 3 | `raw`, `staging`, `marts` in the **same location as the bucket** | External tables need the bucket and the dataset in the same location. The datasets mirror the PostgreSQL schemas. |
| `google_service_account.pipeline` | `deng-pipeline` | The identity the pipeline runs as |
| IAM | `storage.objectAdmin` **on the bucket only**, `bigquery.dataEditor` **on the three datasets only**, `bigquery.jobUser` on the project, `iam.serviceAccountTokenCreator` on the service account for the `operators` | Least privilege. No credentials are written to the code, `.tfvars` or Terraform state. |

---

## 5. Evolution from Architecture v0.1

| Version | State | Diagram |
|---|---|---|
| v0.1, week 3 (initial pitch) | Plan: Kestra, PostgreSQL locally, GCS + BigQuery + dbt in the cloud, 12-month backfill | [v0.1](docs/archive/architecture-v0.1.svg) |
| v0.2, week 6 (midterm) | Implemented locally: Docker Compose, Kestra, PostgreSQL, `fct_market_snapshot` + summary | [v0.2](docs/archive/architecture-v0.2.svg) |
| v1.0, week 13 (final) | Production on GCP: GCS lake, BigQuery, Terraform. The local path is kept for development and tests | [section 4](#4-architecture-v10-final) |

The v0.1 and v0.2 sections are kept unchanged in [`docs/archive/README.md`](docs/archive/README.md). The tables below list what changed and why.

### Changes from v0.1 to v0.2 (midterm)

| Area | v0.1 plan | v0.2 (implemented) | Why |
|---|---|---|---|
| Schedule | daily | **daily** (02:00 UTC), incremental | Unchanged. During development we tried every 5 minutes: 288 runs/day, most loading 0 markets. The analysis uses daily prices and day-based horizons, and only ~30–40 in-scope markets close per day, so fresher data changes no result. A daily run also gives new markets a few hours to settle disputes. |
| Initial backfill | 12 months | **30 days** (`LOOKBACK_DAYS`) | A reviewer can reproduce the backfill in about 10 minutes (~1,000 price-history calls plus ~250–1,000 market pages, instead of ~15,000 calls) |
| Incremental key | `closedTime` of the previous day | **watermark** = end of the last successful *incremental* market window (`raw.ingestion_log.incremental`), minus a 15-minute overlap | Independent of the schedule: missed or failed runs are covered by the next run, also after a pause longer than `LOOKBACK_DAYS` (the window then starts at the watermark, not at the look-back limit, and a warning is logged); the overlap catches markets that show up in the API late (Gamma's CDN caches answers for 5 minutes, less than the 15-minute overlap). Manual windows (reruns, backfills) do not move the watermark, so they cannot hide a gap before them |

### Changes from v0.2 to v1.0 (final)

| Area | v0.2 (midterm) | v1.0 (final) | Why |
|---|---|---|---|
| Storage | PostgreSQL | **GCS lake + BigQuery** (production). PostgreSQL kept as `STORAGE_BACKEND=postgres` for development and the SQL integration tests | The course requires cloud storage for production. The local path stays useful: fast tests, no cloud costs, offline development. Both backends implement the same `Store` interface ([`store.py`](ingestion/polymarket_pipeline/store.py)), so `cli.py` is the same for both. |
| Lake layout | – (v0.1 plan: one partition per load date, overwritten) | **Append-only** objects under `ingest_date=` partitions. Object names contain the run id (Kestra execution id, or `manual`) **and the write time**, so no write ever replaces an object. Staging keeps the **latest** record per market (for prices: the latest non-empty one). | Overwriting would lose data: a load-date partition holds markets from several runs, and two manual runs on the same day (both `manual`) or a Kestra retry would otherwise replace each other's objects. Append-only keeps a full audit trail of every fetch and needs no deletes. Reruns and retries only add objects, and the dedup in staging makes them idempotent ([7.3](#73-run-the-production-pipeline-on-google-cloud) step 9). |
| Raw layer in BigQuery | – | **External tables** over the lake (hive-partitioned by `ingest_date`) | The lake stays the only copy of the raw data, so no load job can get out of sync with it. At ~80 MB, a full scan costs nothing. At a larger scale we would load the data into native partitioned raw tables (see [Known limitations](#9-known-limitations)). |
| Transformation tool | v0.1 plan: dbt | **Plain BigQuery SQL** ([`transformations/sql/bigquery/`](transformations/sql/bigquery/)) run by the same CLI | The same rules as the PostgreSQL SQL, file by file, and the same publish-only-if-checks-pass behaviour. dbt would add a second tool and project layout without a feature we need at this size (we already have tests, checks and a run log). |
| Publishing | one PostgreSQL transaction | **Write-audit-publish**: candidate tables, then checks, then one BigQuery transaction (`DELETE` + `INSERT` for all three tables) | BigQuery DDL cannot run inside a transaction, so the rebuild happens beforehand in candidate tables. Analysts never see a half-published or failing state, and the three tables always come from the same build. |
| Incremental marts | v0.2 note: "BigQuery will use `MERGE`" | **Full rebuild** on every run (~30 s) | 939 markets and 2,799 snapshot rows. `MERGE` would add complexity and gain nothing. A full rebuild also applies a rule change (e.g. a new tag mapping) to all history at once. |
| Data model | `fct_market_snapshot` + summary | + **`dim_market`** (dimension) and **`fct_price_daily`** (fact). `dim_event` from v0.1 **dropped** | `event_id` and `event_title` are attributes of the market, and no analysis groups by event attributes. A separate event dimension would hold two columns. |
| Horizon reference | `closedTime` | **`decision_time`** = the earlier of the scheduled end (`endDate`) and `closedTime`; the 30-day rule counts the days open until then | `closedTime` is often weeks after the event (elections close after certification): half of the 1-day snapshots showed the result already, and calibration looked far better than it is (see [Results](#results-backfill-of-2026-12-09)). Found in the final review: 1-day calibration error 0.033 with `closedTime`, 0.075 with `decision_time` (details in the [archive](docs/archive/README.md#correction-of-the-horizon-reference-final-review)). |
| Security | DB passwords in `.env` | GCP access through a **service account with least privilege** (objects in one bucket, data editor on three datasets, job user). **No key file:** operators impersonate it with short-lived tokens. | A leaked file gives no long-lived access, and no secret is committed or put into the image. |
| Data quality | 10 checks on the snapshot (correctness, completeness) | **17 checks**: also `dim_market` and `fct_price_daily`, plus a **volume** check (blocks publishing) and a **freshness** check (warning) | The correctness checks could not notice that data stopped arriving or that half of it disappeared. |
| Schedule | local flow, daily | the **GCP flow** is scheduled daily at 02:00 UTC. The local flow runs only manually (schedule `disabled`). | Only one production schedule calls the API. |

---

## 6. Data model

The final model is in BigQuery. It is a **star schema**: two fact tables share the dimension `dim_market`.

| Table | Layer · type | Grain (one row = …) | Purpose |
|---|---|---|---|
| `raw.markets` | raw · external table over GCS | one market record written by one run (several per market over time) | Unchanged Gamma record (JSON text) plus `closed_time`, `run_id`, `ingested_at` |
| `raw.price_history` | raw · external table over GCS | one price-history fetch (market × run) | Unchanged CLOB response plus `point_count`, `fetched_at` |
| `raw.ingestion_log` | raw · native table | one pipeline step execution | Run log and incremental watermark |
| `staging.stg_markets` | staging · view | one market (latest record) | Parsed, typed, categorised, scope decision with `exclusion_reason` |
| `staging.stg_price_fetches` | staging · view | one market (latest fetch) | `fetch_attempts`, `point_count`: drives the retry of empty histories |
| `staging.stg_price_history` | staging · view | one market × price point | Typed price series |
| **`marts.dim_market`** | mart · **dimension** | one in-scope binary market | Question, event, category, tags, dates (`start_time`, `end_time`, `closed_time`, **`decision_time`** = the earlier of end and close), volume, resolved **outcome** (0/1) |
| **`marts.fct_market_snapshot`** | mart · **fact** | one in-scope market × one horizon (30/7/1 days before `decision_time`) | Measures: `implied_prob`, `squared_error`, `staleness_hours`, `prob_bucket`. **The core table for calibration and the ML training set** (features at the horizon → `outcome` label). |
| **`marts.fct_price_daily`** | mart · **fact** | one in-scope market × one day | Daily Yes price and `days_to_close`, for price trajectories and ML features beyond the three fixed horizons. The price of a day is CLOB's daily point at **00:00 UTC**, i.e. the price at the start of that day (checked against minute prices: 233 of 233 days with a price move) |
| `marts.mart_calibration_summary` | mart · view | one category × horizon × 10% probability bucket (+ `category = 'all'`) | Market count, mean implied probability, observed frequency, calibration gap, Brier score. Directly answers the analyst questions in [section 1](#1-problem-and-use-case). |
| `marts.dq_results` | mart · view | one data-quality check | Failing-row count and severity on the published tables |

Key: `market_id` links each fact to `dim_market` (checked by `snapshot_market_in_dim_market`). `fct_market_snapshot` also carries `category`, `closed_date` and `volume_usd` from the dimension on purpose: `category` and `closed_date` are its partition and cluster keys, so the usual filters prune data without a join.

**How an analyst uses it:**
```sql
-- Calibration of high-volume politics markets 7 days before their end, by bucket.
select f.prob_bucket, count(*) n, avg(f.implied_prob) priced, avg(f.outcome) happened
  from marts.fct_market_snapshot f join marts.dim_market d using (market_id)
 where f.category = 'politics' and f.horizon_days = 7 and d.volume_usd > 100000
 group by 1 order by 1;
```

### Partitioning and clustering

| Table | Partitioned by | Clustered by | Query pattern it serves |
|---|---|---|---|
| `fct_market_snapshot` | `DATE_TRUNC(closed_date, MONTH)` | `category, horizon_days` | Analysts compare periods ("markets that closed in Q4") and always group or filter by category and horizon (every question in section 1, and the summary view). |
| `fct_price_daily` | `DATE_TRUNC(price_date, MONTH)` | `market_id` | Time-range scans for features, and the trajectory of single markets (`where market_id = …`). |
| `dim_market` | – (small) | `category, market_id` | Joins on `market_id`, filters on category |
| `raw.ingestion_log` | `TIMESTAMP_TRUNC(started_at, MONTH)` | – | The watermark and the run history read recent rows |
| `raw.*` external | hive partitions `ingest_date` in the lake | – | Lets a query restrict the read to certain load days |

**Monthly, not daily** partitions: one day holds only ~30–100 in-scope markets (snapshot) or a few thousand prices, so daily partitions would be tiny and close to BigQuery's partition limit after a few years of backfill. Monthly partitions still prune by period. Honest note: at the size of the 30-day backfill (2,799 snapshot rows, 104,016 daily prices) pruning saves almost nothing. The layout is chosen for a 12-month-plus backfill, which `LOOKBACK_DAYS` allows. The resulting partitions can be checked with query 8 in [7.3](#73-run-the-production-pipeline-on-google-cloud).

The local PostgreSQL path ([`transformations/sql/`](transformations/sql/)) builds the same `raw` → `staging` → `fct_market_snapshot` → `mart_calibration_summary` chain. It does not build `dim_market` and `fct_price_daily`: those exist only in production. For the same markets, both paths give the same snapshot rows (checked on 2026-12-10: all 36 rows of the 12 markets in both databases identical, including `horizon_ts`).

### Results (backfill of 2026-12-09)

What the data product answered after the 30-day backfill: 939 in-scope markets that closed between 2026-11-09 and 2026-12-09, 2,799 snapshots. **Calibration error** below is the market-weighted mean |calibration gap| over the 10 probability buckets (lower = better calibrated). It is computed from `marts.mart_calibration_summary` with the query below the tables. The Brier score mixes calibration with how decisive the prices are, so it is shown only as a second measure.

**Does calibration improve as the end approaches? Barely.**

| Horizon | Snapshots | Calibration error | Brier score |
|---|---|---|---|
| 30 days | 921 | 0.085 | 0.193 |
| 7 days | 939 | 0.085 | 0.155 |
| 1 day | 939 | 0.075 | 0.135 |

The Brier score falls because prices become more decisive (closer to 0 or 1), but the gap between price and frequency hardly shrinks. (30 days has 18 fewer rows: 14 markets have no price before their 30-day horizon, 4 had no trade for more than 3 days before it.)

**Are politics markets better calibrated than crypto markets? Yes, but economics markets are the best.**

| Category | Markets | Calibration error 30 d / 7 d / 1 d |
|---|---|---|
| economics | 194 | 0.101 / 0.045 / 0.040 |
| politics | 688 | 0.077 / 0.072 / 0.080 |
| crypto | 57 | 0.563 / 0.408 / 0.294 |

Economics markets improve clearly towards the end; politics markets do not improve at all. Crypto is far worse, but it is also the smallest group, and its markets are not independent: the 57 crypto markets come from only 26 events, mostly threshold ladders such as "What price will Bitcoin hit in 2026?" (6 markets, all Yes) or "Extended FDV above ___ one day after launch?" (7 markets). One price move resolves a whole ladder at once. 70 % of them resolved Yes against a mean 30-day price of 29 %. The monthly crypto markets ("Will XRP reach $3.00 in November?", 46 markets) are not in scope: they run exactly 30.0 days to their end, a few minutes short of the 30-day rule.

**Are low-probability outcomes overpriced (favourite-longshot bias)? No: they are underpriced.**

| Horizon | Priced < 10 %: markets · mean price → happened | Priced ≥ 90 %: markets · mean price → happened |
|---|---|---|
| 30 days | 274 · 3.3 % → 12.0 % | 30 · 93.6 % → 86.7 % |
| 7 days | 362 · 2.3 % → 5.8 % | 60 · 95.1 % → 96.7 % |
| 1 day | 395 · 2.0 % → 4.8 % | 85 · 96.5 % → 96.5 % |

Longshots happened two to four times as often as priced (30 days: 33 events where the prices implied ~9), the opposite of the classic bias. The same holds in the middle: 7 days before the end, the buckets 0.1 to 0.5 (422 markets) happened 11–15 percentage points more often than priced. Overall, Yes outcomes were underpriced (Yes rate 0.35, mean price 0.28–0.29).

**Is calibration better for high-volume markets? No clear evidence.** Split at the median volume (USD 22,703), high-volume markets have a lower Brier score at 7 and 1 days (0.144 vs. 0.166 and 0.117 vs. 0.152) but a higher one at 30 days (0.200 vs. 0.187). Among markets priced 0.2–0.8 at 7 days, where the outcome is genuinely open, high volume is slightly *worse* (0.259 vs. 0.239, 160 and 203 markets). High-volume prices get more decisive towards the end; they are not better calibrated where it matters.

**Does the horizon reference bias the results? No.** A market that resolves Yes early closes at its event, so `decision_time` (the earlier of end and close) puts its 7- and 1-day snapshots just before an event that is known to happen. 237 of 939 markets closed more than a day before their scheduled end, and they resolved Yes more often (41 % vs. 33 %; crypto: 51 of 57 markets, 78 % Yes). As a check, every horizon was also measured from the scheduled end, and a market was counted at a horizon only if it was still open then (a selection on what was known at that time, not on the future):

| Horizon | Calibration error: `decision_time` / scheduled end | Priced < 10 %: mean price → happened, `decision_time` / scheduled end |
|---|---|---|
| 30 days | 0.085 / 0.091 | 3.3 % → 12.0 % / 3.8 % → 17.8 % |
| 7 days | 0.085 / 0.069 | 2.3 % → 5.8 % / 2.8 % → 6.1 % |
| 1 day | 0.075 / 0.071 | 2.0 % → 4.8 % / 2.5 % → 5.7 % |

The underpriced longshots and the small improvement towards the end hold under both references. The crypto numbers depend most on the choice, because almost all crypto markets closed early. Query: [`docs/analysis/early_close_check.sql`](docs/analysis/early_close_check.sql).

**How far these results go.** One month, one platform, 939 markets. A bucket with 30–50 markets has a standard error of ±7–9 percentage points on its observed frequency, so single-bucket gaps below ~15 points are not significant. Markets of the same event are correlated. `endDate` is the *scheduled* end: for some markets the result is known a little later (e.g. a vote count), so a 1-day snapshot can still be slightly informed. The numbers change with every daily run. The pipeline answers the questions; a longer `LOOKBACK_DAYS` backfill is what would make the answers robust.

```sql
-- Calibration error per category and horizon (category = 'all' for the pooled rows).
select category, horizon_days, sum(market_count) as markets,
       round(sum(market_count * abs(calibration_gap)) / sum(market_count), 3) as calibration_error
  from marts.mart_calibration_summary
 group by 1, 2 order by 1, 2 desc;
```

---

## 7. Setup and verification

The assessed pipeline is the **production pipeline on Google Cloud** ([7.3](#73-run-the-production-pipeline-on-google-cloud)): about 15 minutes of setup and a 6-minute backfill. The local pipeline ([7.4](#74-run-the-local-pipeline-development)) is optional and needs only Docker.

### 7.1 Prerequisites

- Docker Desktop (macOS, or Windows with WSL2) or Docker Engine with Compose v2, ~4 GB of free RAM, free ports **8080** (Kestra) and **5433** (PostgreSQL; both can be changed in `.env`).
- For Google Cloud: a GCP project with billing enabled where your account is **Owner** (Terraform creates IAM bindings), [Terraform](https://developer.hashicorp.com/terraform/install) ≥ 1.6 and the [gcloud CLI](https://cloud.google.com/sdk/docs/install) (includes `bq`).
- Not needed: API keys, a service-account key file, or a VPN in Switzerland (the pipeline gets around the Swiss DNS block itself; `curl` to the API from your computer may still fail).

Cost: the backfill stores ~83 MB in the bucket, and one run bills ~2 GB in BigQuery (measured: 90 jobs, 1.8 GB). A month of daily runs stays within BigQuery's free tier (1 TiB of queries per month) and costs less than USD 0.01 in storage. Every query is capped at 10 GiB billed (`BQ_MAX_BYTES_BILLED`).

### 7.2 Get the code

```bash
git clone https://github.com/danypolgar/deng.git
cd deng
cp .env.example .env
```

### 7.3 Run the production pipeline on Google Cloud

Replace `<project-id>` with your GCP project ID.

**Set up (once)**

1. Log in to Google Cloud (each command opens a browser):
   ```bash
   gcloud auth login
   gcloud auth application-default login     # credentials for Terraform
   gcloud config set project <project-id>
   ```
2. Create the infrastructure. In `terraform/terraform.tfvars`, set `project_id` and `operators = ["user:<your Google email>"]`:
   ```bash
   cp terraform/terraform.tfvars.example terraform/terraform.tfvars   # then edit the two values
   terraform -chdir=terraform init
   terraform -chdir=terraform apply
   ```
   **Result:** `Apply complete! Resources: 15 added`: the bucket `<project-id>-polymarket-lake`, the datasets `raw`, `staging` and `marts`, and the service account `deng-pipeline@<project-id>.iam.gserviceaccount.com`.
3. Copy `GCP_PROJECT` and `GCS_BUCKET` (and `BQ_LOCATION` if you changed the region) from this output into `.env`:
   ```bash
   terraform -chdir=terraform output env
   ```
4. Make a credentials file that impersonates the service account (no key file), then restore your own credentials:
   ```bash
   gcloud auth application-default login \
     --impersonate-service-account="$(terraform -chdir=terraform output -raw service_account)"
   cp ~/.config/gcloud/application_default_credentials.json ~/.config/gcloud/deng-pipeline-adc.json
   gcloud auth application-default login     # optional: your own credentials again, for Terraform
   ```
   `.env` already points to this file (`GCP_CREDENTIALS_FILE`). It holds your login, which may get short-lived tokens for the service account; the pipeline can do only what the service account can do.
5. Start the stack and create the BigQuery tables and views:
   ```bash
   docker compose up -d --build
   docker compose --profile gcp run --rm pipeline-gcp
   ```
   **Result:** the last line is `Schema is up to date (gcp)`. If it fails with `Permission 'iam.serviceAccounts.getAccessToken' denied`, wait 5 minutes (IAM propagation) and run the second command again.

**Run**

6. Open http://localhost:8080 and log in with `KESTRA_USER` / `KESTRA_PASSWORD` from `.env` (default `admin@kestra.io` / `ChangeMe123`). Open **Flows** → **`polymarket_pipeline_gcp`**, click **Execute**, leave both inputs empty and click **Execute** again.
   **Result:** the first execution is the 30-day backfill. After approximately 6 minutes all 4 tasks show `SUCCESS`: `ingest_markets` → `ingest_prices` → `transform` → `dq_check`.

   *Reference run, 2026-12-09:* `ingest_markets` 2 m 14 s, `ingest_prices` 2 m 57 s, `transform` 36 s, `dq_check` 5 s, total 5 m 54 s. 8,727 markets and 1,027 price histories in the lake (~83 MB).

   Later executions (daily at 02:00 UTC) are incremental and take 1 to 2 minutes:

   ![Incremental production run in Kestra (2026-12-10): ingest_markets 21.8 s, ingest_prices 25.7 s, transform 39.7 s, dq_check 5.5 s, total 1 m 33.5 s](docs/screenshots/kestra-execution-gcp.png)

      *Incremental run of the final version, 2026-12-10 (execution `3tluVM8OzwVF2WoGk40Gp7`, times in CET): markets closed since the previous run (114 loaded), 48 new price histories, `fct_market_snapshot` rebuilt with 2,943 rows, all 4 tasks succeeded in 1 m 33.5 s.*

**Verify**

7. Check the lake: `gcloud storage ls "gs://<project-id>-polymarket-lake/raw/markets/"`.
   **Result:** one `ingest_date=YYYY-MM-DD/` folder per load day (plus the empty `ingest_date=1970-01-01/` that `init-db` creates).
8. Do the queries below in the [BigQuery console](https://console.cloud.google.com/bigquery) or with `bq query --use_legacy_sql=false '<query>'`, and compare each result with its comment. The queries in [Results](#results-backfill-of-2026-12-09) and [`docs/analysis/early_close_check.sql`](docs/analysis/early_close_check.sql) reproduce the result tables (the numbers depend on the day of the backfill).

```sql
-- 1. Run log. Expect status = success for markets, prices, transform, dq_check.
select run_id, step, status, window_start, window_end, records_fetched, records_loaded, records_failed, finished_at
  from raw.ingestion_log order by started_at desc limit 12;

-- 2. Lake vs. curated: raw_rows >= markets (append-only lake), dim_market = in-scope markets.
select (select count(*) from raw.markets) raw_rows, (select count(distinct market_id) from raw.markets) markets,
       (select count(*) from staging.stg_markets where in_scope) in_scope, (select count(*) from marts.dim_market) dim_market;

-- 3. Scope decisions (in scope ~1,000, the rest excluded with a reason).
select coalesce(exclusion_reason, '(in scope)') reason, count(*) n from staging.stg_markets group by 1 order by 2 desc;

-- 4. Core fact table per category and horizon (~2,800 rows in total).
select category, horizon_days, count(*) n from marts.fct_market_snapshot group by 1, 2 order by 1, 2;

-- 5. Grain / idempotency: both numbers equal, before and after a rerun (step 9).
select count(*) as row_count, count(distinct format('%s|%d', market_id, horizon_days)) as distinct_keys
  from marts.fct_market_snapshot;

-- 6. Data-quality checks on the published tables: every 'error' check has failing_rows = 0.
select * from marts.dq_results order by severity, check_name;

-- 7. The analyst's view: calibration 7 days before the end, all categories.
select prob_bucket, market_count, mean_implied_prob, observed_frequency, calibration_gap, brier_score
  from marts.mart_calibration_summary where category = 'all' and horizon_days = 7 order by prob_bucket;

-- 8. Partitioning: one partition per month of closed_date / price_date.
select table_name, partition_id, total_rows from marts.INFORMATION_SCHEMA.PARTITIONS
 where table_name like 'fct%' order by 1, 2;
```

*Reference values, 2026-12-09:* query 2 gives 8,727 markets, 939 in scope, 939 `dim_market` rows. Query 5 gives 2,799 = 2,799. Query 6 shows 13 `error` and 4 `warn` checks, all with 0 failing rows. If the newest market is older than 48 h (no run for 2 days), `freshness_newest_market_older_than_48h` shows its age in hours: run the flow once.

9. Rerun a window (idempotency): execute the flow with `window_start = 2026-12-01T00:00:00Z` and `window_end = 2026-12-03T00:00:00Z` (use a window inside the loaded period), then do queries 2 and 5 again.
   **Result:** `raw_rows` grows (the lake keeps every fetch), but `markets`, `dim_market` and query 5 do not change. *Reference: raw_rows 8,727 → 9,088, every curated count unchanged.*
10. Optional: see the write-audit-publish gate fail safely. Upload a price outside [0, 1] and run `transform`:
    ```bash
    M=$(bq query --use_legacy_sql=false --format=csv 'select market_id from marts.dim_market limit 1' | tail -1)
    echo "{\"market_id\":\"$M\",\"token_id\":\"x\",\"run_id\":\"dq-test\",\"fetched_at\":\"2030-01-01 00:00:00+00:00\",\"point_count\":1,\"payload\":\"{\\\"history\\\":[{\\\"t\\\":1764000000,\\\"p\\\":1.5}]}\"}" > /tmp/bad.json
    gcloud storage cp /tmp/bad.json "gs://<project-id>-polymarket-lake/raw/price_history/ingest_date=2030-01-01/dq-test.json"
    docker compose --profile gcp run --rm pipeline-gcp python -m polymarket_pipeline transform
    ```
    **Result:** `FAIL stg_price_in_0_1`, `FAIL price_daily_in_0_1`, `the marts were not changed`, exit code 1. Query 5 and `max(built_at)` of `marts.fct_market_snapshot` do not change. Remove the test object again: `gcloud storage rm "gs://<project-id>-polymarket-lake/raw/price_history/ingest_date=2030-01-01/dq-test.json"`.

**Clean up**

11. The bucket and the datasets are protected against accidental deletion. Empty them, then destroy (**deletes all cloud data**):
    ```bash
    gcloud storage rm -r "gs://<project-id>-polymarket-lake/**"
    for d in raw staging marts; do bq rm -r -f -d "<project-id>:$d"; done
    terraform -chdir=terraform destroy
    ```

### 7.4 Run the local pipeline (development)

Optional. Writes to PostgreSQL instead of GCP and needs no cloud account.

1. Do [7.2](#72-get-the-code) and start the stack: `docker compose up -d --build`. Wait ~30 seconds for Kestra.
2. In Kestra (http://localhost:8080, login as in 7.3 step 6), execute the flow **`polymarket_pipeline`** with empty inputs.
   **Result:** the 30-day backfill; after approximately 6 minutes (up to 12 when Gamma needs the `endDate` fallback) all 4 tasks show `SUCCESS`. The local flow has no schedule.
3. Open `docker compose exec postgres psql -U polymarket -d polymarket` (or a SQL client on `localhost:5433`) and check the result:
   ```sql
   select step, status, records_loaded, finished_at from raw.ingestion_log order by log_id desc limit 4;  -- all success
   select count(*) as rows, count(distinct (market_id, horizon_days)) as distinct_keys
     from marts.fct_market_snapshot;                                                        -- ~2,800, both equal
   select * from marts.dq_results order by severity, check_name;                         -- every error check 0
   select * from marts.mart_calibration_summary where category = 'all' and horizon_days = 7 order by prob_bucket;
   ```

Each step can also run without Kestra, e.g. `docker compose run --rm pipeline python -m polymarket_pipeline transform` (local) or `docker compose --profile gcp run --rm pipeline-gcp python -m polymarket_pipeline transform` (GCP).

### 7.5 Reruns, recovery and tests

- **Rerun or backfill a window:** execute either flow with `window_start` and `window_end` (as in 7.3 step 9). The curated counts do not change for a window that is already loaded. A manual window does not move the watermark, so the next scheduled run still continues where the last incremental run ended.
- **Recover a failed execution:** click **Restart** in the Kestra execution, or (production flow) wait for the next scheduled run: it continues from the watermark and fetches the missing price histories. If the first backfill failed, the next execution with empty inputs repeats it.
- **Tests:** `docker compose run --rm test`. **Result:** `43 passed`: 22 unit tests (5 check the GCP backend offline) and 21 SQL integration tests on a temporary PostgreSQL database. They cover the scope rules, no look-ahead, the staleness limit, the buckets, the data-quality gate, the volume and freshness checks, empty refetches, the `decision_time` horizons, idempotency, the retries and the watermark. GitHub Actions runs them on every push.

### 7.6 Troubleshooting

| If | Then |
|---|---|
| `Permission 'iam.serviceAccounts.getAccessToken' denied` | Wait 5 minutes after `terraform apply` (IAM propagation). Make sure that `operators` in `terraform.tfvars` has your account. |
| `STORAGE_BACKEND=gcp needs GCP_PROJECT and GCS_BUCKET` | Copy the values of `terraform -chdir=terraform output env` into `.env`. For Kestra, run `docker compose up -d` after the change. |
| `invalid mount config` / `bind source path does not exist` | `GCP_CREDENTIALS_FILE` in `.env` must be the absolute path of the file from step 6. |
| Kestra task: `Volumes are disabled` | Run `docker compose up -d` so that Kestra starts with the `volume-enabled` configuration from `docker-compose.yml`. |
| Linux: `Permission denied` on `/secrets/gcp-credentials.json` | The task runs as uid 10001. Put the credentials file in a directory only you can open and run `chmod 644` on the file (see [Known limitations](#9-known-limitations)). |
| A Kestra task shows `No such image: deng-pipeline:latest` | Run `docker compose build pipeline`. |
| Docker shows `port is already allocated` | Change `KESTRA_HOST_PORT` or `PG_HOST_PORT` in `.env`. Run `docker compose up -d`. |
| The Kestra page shows `404 page not found` | Another program uses port 8080. Set `KESTRA_HOST_PORT=8088` in `.env`. Run `docker compose up -d`. Open http://localhost:8088. |
| `ingest_markets` shows connection timeouts | Make sure that your network allows HTTPS to `1.1.1.1`. If it does not, set `DOH_URL=` (empty) in `.env` and use a VPN. |
| Kestra does not show a change in `orchestration/flows/` | Run `docker compose restart kestra`. Kestra reads the flows only when it starts. |

### 7.7 Stop and reset

- `docker compose down` stops the stack and keeps the data. While it is stopped, the daily schedule does not run; the next run catches up from the watermark.
- `docker compose down -v` also deletes the local PostgreSQL data and the Kestra history (the next local execution backfills again). The GCS lake and BigQuery are not changed; to remove them, see 7.3 step 11.

---

## 8. Repository structure

```
.
├── README.md
├── docs/                       # architecture v1.0 (.mmd, rendered in README), screenshots
│   ├── analysis/               # robustness query for the results (section 6)
│   └── archive/                # v0.1 and v0.2 architecture (README sections + diagrams), plan, challenges
├── .github/workflows/ci.yml    # GitHub Actions: tests with a Postgres service, Docker build, terraform fmt/validate
├── docker-compose.yml          # postgres, pipeline (image + init-db), pipeline-gcp (profile gcp), kestra, kestra-postgres, test
├── .dockerignore               # allowlist: only code, SQL and requirements go into the build
├── .env.example                # configuration template (no secrets committed)
├── terraform/                  # GCP: bucket, datasets, service account, IAM (no keys)
│   ├── main.tf  variables.tf  outputs.tf  versions.tf
│   └── terraform.tfvars.example
├── ingestion/
│   ├── Dockerfile              # multi-stage: build (venv) → runtime (deng-pipeline:latest) → test
│   ├── requirements.txt        # direct dependencies
│   ├── requirements.lock       # all dependencies, exact versions (installed by the image)
│   ├── requirements-dev.txt
│   ├── polymarket_pipeline/    # Python package (CLI: python -m polymarket_pipeline)
│   │   ├── cli.py              # commands, load-window logic (same for both backends)
│   │   ├── store.py            # Store interface + PostgreSQL backend; STORAGE_BACKEND selects the backend
│   │   ├── gcp.py              # GCS lake writes, BigQuery schema, write-audit-publish
│   │   ├── db.py               # PostgreSQL access
│   │   ├── config.py           # settings from environment variables
│   │   ├── http_client.py      # throttled session with retries
│   │   ├── doh.py              # DNS-over-HTTPS for the API hosts (Swiss DNS block)
│   │   ├── gamma.py            # Gamma API: closed markets (keyset paging)
│   │   └── clob.py             # CLOB API: price history
│   └── tests/                  # unit tests + SQL integration tests (see 7.5)
├── transformations/sql/
│   ├── 00_raw.sql … 40_dq_checks.sql   # PostgreSQL (local/dev path)
│   └── bigquery/
│       ├── 00_raw.sql          # external tables over the lake, ingestion_log
│       ├── 10_staging.sql      # tag map, stg_markets, stg_price_fetches, stg_price_history
│       ├── 20_build.sql        # build views: dim_market, fct_market_snapshot, fct_price_daily
│       ├── 30_marts.sql        # published tables (partitioning, clustering), calibration summary
│       └── 40_dq_checks.sql    # checks, run on the candidates (transform) and on marts (dq-check)
└── orchestration/flows/
    ├── polymarket_pipeline_gcp.yml   # PRODUCTION: daily schedule, retries, backfill inputs → GCS + BigQuery
    └── polymarket_pipeline.yml       # local PostgreSQL flow (manual runs)
```

## 9. Known limitations

Grouped by what they affect. The first group matters for anyone who uses the results; the others matter for running and extending the pipeline. [Possible improvements](#possible-improvements) lists what we would do about them.

### Results and their interpretation

- **Small sample, one platform.** 30 days give ~1,000 markets (crypto only ~60), all from Polymarket. Several category × horizon × bucket cells have fewer than 30 markets and should not be over-interpreted, and the results may not hold for other prediction markets. A longer `LOOKBACK_DAYS` gives more data at the cost of a longer backfill.
- **Narrow topic scope.** Sports and every market outside politics, crypto and economics are excluded: in the 30-day backfill 359 markets, 28 % of the markets that pass every other rule (mostly culture, tech/AI and celebrities). The category comes from a hand-maintained tag list, so a relevant market with an unmapped tag is excluded too (`staging.stg_markets where exclusion_reason = 'out_of_scope_category'`).
- **Scheduled end vs. actual event.** Horizons are measured from `decision_time`. `endDate` is the *scheduled* end: when the result becomes known a little later (e.g. a vote count), a 1-day snapshot can still be partly informed. Markets that close early because the event happened are measured from their close; the check in [Results](#results-backfill-of-2026-12-09) shows that measuring from the scheduled end does not change the main results.
- **The 30-day rule at its edge.** Monthly markets that run exactly 30.0 days (e.g. 46 crypto "… in November?" markets) miss the rule by minutes and are out of scope for all horizons. A market just over the limit often has no daily price before its 30-day horizon (14 of 939), so the 30-day results lean slightly towards longer-running markets.
- **Daily prices.** Calibration uses daily prices (`fidelity=1440`). A daily point is the price at 00:00 UTC, so a snapshot's price is up to ~24 h older than its horizon (`staleness_hours`). This adds no look-ahead: the point does not contain the trading of the day it is stamped with.
- **`fct_price_daily` includes prices after `decision_time`.** 9,085 of 104,016 rows (8.7 %) lie between `decision_time` and the close and can already show the result. For ML features, filter on `price_ts < decision_time` from `dim_market`; `days_to_close` counts to the close. `fct_market_snapshot` is not affected.

### Source data and ingestion

- **Gamma query timeout.** Gamma stops each query after ~2 s (HTTP 500). Newest-first paging by `closedTime` reaches back ~38,000 closed markets, which since late October 2026 is a bit less than 30 days. `gamma.py` then reads the rest of the window in 7-day `endDate` slices (1 year before to 2 years after the gap), and a slice that also times out in `endDate` order. The log line `WARNING Gamma closedTime paging stopped at …` shows that the fallback ran (on 2026-12-09 the backfill did not need it). Markets without an `endDate` (0.2 % of the loaded markets) cannot be found by the fallback, so they are missing from the oldest part of a long backfill.
- **Corrections after close.** Incremental runs read markets by close time. A market changed after it closed (e.g. a disputed resolution) is only picked up by an explicit rerun of its window.
- **Empty or shortened price histories.** An in-scope market with an empty CLOB history is fetched again by the next runs, at most 3 times; after that the `in_scope_market_with_empty_price_history` warning reports it. An empty refetch never replaces existing prices, but a shorter non-empty one does: the pipeline cannot tell a truncated history from a corrected one.
- **Access from Switzerland.** Swiss ISPs block `*.polymarket.com` via DNS (Swiss Gambling Act). `doh.py` resolves only the two API hosts through DNS-over-HTTPS (`DOH_URL`, default Cloudflare `1.1.1.1`); TLS still checks the real certificate, and the normal DNS is used if DoH is unreachable. Tested with Swisscom DNS (`--dns 195.186.1.111`). Set `DOH_URL=` (empty) to turn it off.

### Data-quality checks

- **Volume check vs. intentional rule changes.** `snapshot_row_count_drop_over_20pct` compares with the last successful publish, so a deliberate change that removes more than 20 % of the rows (e.g. a stricter `min_volume_usd` in `config.py`) is blocked like a data loss. There is no override switch: the operator logs the new count as a successful `transform` row in `raw.ingestion_log` or lowers the threshold in the SQL. A slow decline below 20 % per run is not caught.
- **Freshness depends on the schedule.** The 48 h threshold assumes the daily run. A manual backfill of an old window does not count as fresh, and a day without any closed market would also warn (in the 30-day backfill at least 17 loaded markets closed every day).

### Warehouse design at larger scale

- **Full rebuild, repeated lake scans.** The marts are rebuilt on every run (~1 s in PostgreSQL, ~35 s in BigQuery) instead of the `MERGE` planned in v0.1 ([section 5](#changes-from-v02-to-v10-final)). `staging.stg_markets` is a view, so the build views and five checks read the lake again (~10 scans per `transform`). Free at 83 MB; at ~100× the data, materialise staging once per run and revisit `MERGE`.
- **Append-only lake without compaction.** Every fetch adds an object (~1,000 after the backfill), and the external tables read all of them. For years of data we would load the lake into native partitioned raw tables and compact old objects. Do **not** add an age-based delete rule to the bucket: staging keeps the latest record of every market, so deleting old objects would silently drop markets.
- **Schema changes of a published table.** Publishing replaces rows (`DELETE` + `INSERT`) because BigQuery cannot run DDL in a transaction. A new column in a build view needs an `ALTER TABLE … ADD COLUMN` in `30_marts.sql` (as done for `decision_time`) or a one-time `bq rm` of the `marts` table.
- **Two SQL dialects.** PostgreSQL and BigQuery implement the same rules twice, so a rule change must be made in both files. A unit test keeps the tag map equal, and a comparison on 2026-12-10 gave identical snapshot rows (36 of 36) for the markets in both databases. Prices are `numeric` in PostgreSQL and `FLOAT64` in BigQuery.

### Operations and security

- **Kestra runs locally.** The data path is entirely in GCP, but the orchestrator is the Docker Compose Kestra on the developer's computer: the daily schedule runs only while that computer runs. A hosted Kestra (or Cloud Run jobs plus Cloud Scheduler) is out of scope.
- **No alerting.** A failed run is visible only in the Kestra UI and in `raw.ingestion_log`. Nobody is notified, and the freshness warning only appears at the next run.
- **Credentials from a user login.** The pipeline impersonates the service account with the operator's login (no key file). If that login is revoked or expires, the pipeline stops until step 4 of [7.3](#73-run-the-production-pipeline-on-google-cloud) is repeated. On Linux the mounted file needs mode 644 in a private directory (task containers run as uid 10001). An unattended deployment would use a service account attached to a GCP runtime, with no file at all.
- **Terraform state is local.** `terraform.tfstate` is on the computer that ran `apply` (git-ignored), so the other team member cannot change the infrastructure. A team setup keeps it in a GCS backend bucket.
- **No spending limit.** The 10 GiB per-query cap limits a single query, not the monthly total. A billing budget alert needs the billing account and is not in the Terraform code.
- **Local development stack.** Kestra runs as root to use the Docker socket (control over the host's Docker), database passwords reach the task containers as Kestra environment variables, and the Kestra login is a basic-auth user from `.env`. Acceptable for local development, not for production ([Docker setup](#docker-setup) lists what we hardened). Kestra 2.0 supports neither flow-level `pluginDefaults` nor YAML anchors, so shared task settings are repeated in each task.

### Possible improvements

Ordered by what we would do first if the project continued.

| Improvement | Solves | Effort |
|---|---|---|
| Longer backfill (`LOOKBACK_DAYS=365`) and confidence intervals in `mart_calibration_summary` | Results that are statistically robust (see [Results](#results-backfill-of-2026-12-09)) | Low: a setting and a column, ~1 h backfill |
| Failure notification (Kestra `errors` handler → e-mail or Slack, secret in Kestra's secret store) | Silent failures of the daily run | Low |
| Terraform state in a GCS backend, budget alert in Terraform | Team access to the infrastructure, monthly cost limit | Low |
| Automated BigQuery test in CI (fixtures into a test dataset, compare with the PostgreSQL results) | The BigQuery SQL is today checked only offline and by one manual comparison | Medium: needs GCP credentials in CI (workload identity federation) |
| Materialise `stg_markets` once per run; load the lake into native partitioned raw tables and compact old objects | Repeated lake scans, growing cost of external tables | Medium |
| Cloud Run job + Cloud Scheduler (or a hosted Kestra) with an attached service account | Dependency on a developer computer and a user login | Medium |
| Incremental `MERGE` into the marts | Full rebuild time at ~100× the data | Medium |
| Intraday prices, other platforms (e.g. Kalshi) | Single platform, daily resolution | High |

Not planned: **streaming** (e.g. Kafka). Calibration needs resolved markets; a market resolves once, and a daily batch adds at most one day of delay to an analysis that compares months. Streaming would add a broker and state handling for no analytical gain.
