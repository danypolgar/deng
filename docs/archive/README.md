# Archive: earlier versions of the README

These sections are copied **unchanged** from the README as it was before the final submission: the original plan (Architecture v0.1, initial pitch), the midterm architecture (v0.2), the project plan and the anticipated challenges. They describe earlier states of the project, not the current one. Links into the README may point to sections that have since been renumbered.

The current documentation is the [README](../../README.md). [Section 5](../../README.md#5-evolution-from-architecture-v01) lists what changed between the versions and why.

---

## 4. Architecture v0.1 (initial plan)

![Architecture v0.1: initial plan](architecture-v0.1.svg)

Solid = planned final cloud path, dashed = local/midterm path. Source: [`docs/architecture-v0.1.mmd`](architecture-v0.1.mmd).

> This section is the **original plan** from the initial pitch and is kept unchanged for comparison. Several points (12-month backfill, load-date partitions, `MERGE`) were changed during implementation. See [section 5](#5-architecture-v02-midterm) for what we built and why.

**Pipeline steps**
1. **Ingest markets:** page through Gamma `/markets` for closed markets in the load window, apply scope filters, and write the raw JSON pages.
2. **Ingest price history:** for each new market, fetch the daily price series of the **Yes** token from the CLOB API and write the raw JSON.
3. **Land raw data:** midterm: PostgreSQL (`raw` schema, JSONB). Final: GCS at `gs://<bucket>/raw/{markets|prices}/load_date=YYYY-MM-DD/…`, written directly without depending on local storage.
4. **Transform:** parse, type and deduplicate in staging, then build dimensions, facts, snapshots and marts.
5. **Quality checks:** uniqueness, not-null, accepted values, price in [0, 1], and horizon timestamps before close.
6. **Serve:** curated BigQuery tables queried by the analyst.

**Ingestion strategy**
- **Initial backfill:** 12 months of closed markets
- **Daily incremental:** markets whose `closedTime` falls in the previous day (high-water mark on `closedTime`). Price history is fetched only for new markets, because resolved markets no longer change.
- **Idempotency:** raw data is partitioned by load date. Reloads overwrite a partition, and downstream tables are rebuilt with `MERGE` on `market_id`, so reruns do not create duplicates.
- **Failure behaviour:** per-request retries with backoff. A failed market is logged and retried on the next run without blocking the whole batch.

### Technology choices

| Layer | Local (midterm) | Cloud (final) |
|---|---|---|
| Ingestion | Python (`requests`) | Python (`requests`) |
| Data lake | – | Google Cloud Storage |
| Storage / warehouse | PostgreSQL | BigQuery |
| Transformation | SQL | dbt + BigQuery |
| Orchestration | Kestra | Kestra |
| Infrastructure | Docker Compose | Terraform (GCS bucket, BigQuery datasets, service account) |

---

## 5. Architecture v0.2 (midterm)

![Architecture v0.2: midterm](architecture-v0.2.svg)

Solid = implemented (midterm, local Docker Compose). Dashed = planned for the final (GCP). Source: [`docs/architecture-v0.2.mmd`](architecture-v0.2.mmd). Both diagrams are rendered to SVG with [Pele](https://github.com/kepano/pele).

Every Kestra task starts a container from the same image, `deng-pipeline:latest` (Kestra **Docker task runner**), and runs one CLI command: `python -m polymarket_pipeline <ingest-markets|ingest-prices|transform|dq-check>`. The same commands can be run by hand with `docker compose run`, which makes each step testable without the orchestrator.

### Changes since v0.1

| Area | v0.1 plan | v0.2 (implemented) | Why |
|---|---|---|---|
| Schedule | daily | **daily** (02:00 UTC), incremental | Unchanged. During development we tried every 5 minutes: 288 runs/day, most loading 0 markets. The analysis uses daily prices and day-based horizons, and only ~30–40 in-scope markets close per day, so fresher data changes no result. A daily run also gives new markets a few hours to settle disputes. |
| Initial backfill | 12 months | **30 days** (`LOOKBACK_DAYS`) | A reviewer can reproduce the backfill in about 10 minutes (~1,000 price-history calls plus ~250–1,000 market pages, instead of ~15,000 calls) |
| Incremental key | `closedTime` of the previous day | **watermark** = end of the last successful *incremental* market window (`raw.ingestion_log.incremental`), minus a 15-minute overlap | Independent of the schedule: missed or failed runs are covered by the next run, also after a pause longer than `LOOKBACK_DAYS` (the window then starts at the watermark, not at the look-back limit, and a warning is logged); the overlap catches markets that show up in the API late (Gamma's CDN caches answers for 5 minutes, less than the 15-minute overlap). Manual windows (reruns, backfills) do not move the watermark, so they cannot hide a gap before them |

### Docker setup

| Practice | Implementation | Why |
|---|---|---|
| Reproducible images | Base images pinned by digest (multi-arch: arm64 and amd64). Python dependencies installed from `requirements.lock` with exact versions and `--no-deps`, checked with `pip check`. | Every reviewer and CI run gets the same bits. A new upstream release cannot break the build. |
| Small runtime image | Multi-stage build: dependencies go into a venv in a `build` stage; only the venv, code and SQL are copied into `runtime`. The venv has no pip. | Fewer packages, less to patch, 227 MB. |
| Separate test image | `test` stage = runtime + pytest + tests, started with `docker compose run --rm test`. | Production image contains no test code or test tools. |
| No root | Runtime runs as fixed uid/gid `10001`. Code and SQL are owned by root and read-only for that user. | A bug in the pipeline cannot change its own code. |
| Hardened one-shot containers | `read_only: true`, `tmpfs: /tmp`, `cap_drop: [ALL]`, `no-new-privileges` for `pipeline` and `test`. | The pipeline only needs the network and the database. |
| Least-privilege config | Pipeline containers receive only the 5 database settings and `DOH_URL`, not the whole `.env` (no Kestra passwords). | Each container sees only the secrets it needs. |
| Network isolation | `kestra-postgres` is on an internal network that only Kestra can reach. | Task containers cannot read or change Kestra's metadata DB. |
| Ports on localhost only | `127.0.0.1:8080` and `127.0.0.1:5433`. | Kestra and PostgreSQL are not reachable from other computers on the network. |
| Health checks and startup order | PostgreSQL: `pg_isready`. Kestra: `/health` on its management port. `depends_on` waits for healthy DBs and a successful `init-db`. | `docker compose ps` shows `healthy` when the stack is ready. Nothing starts against a DB that is not up. |
| Clear errors | Required `.env` values use `${VAR:?message}`. | Without `.env`, Compose stops with `set PG_DATABASE in .env (cp .env.example .env)` instead of starting with empty passwords. |
| Small build context | `.dockerignore` is an allowlist. | `.git`, `.env`, docs and data never go into the build. |
| Operations | Log rotation (10 MB × 3), `restart: unless-stopped` for long-running services, graceful stop periods. | Logs cannot fill the disk; the stack survives a Docker restart. |
| Checked in CI | hadolint on the Dockerfile, `docker compose config`, image build, and the full test suite inside the compose stack. | A broken Docker setup fails the build before a reviewer sees it. |

### Ingestion design

| Concern | Implementation |
|---|---|
| **Modularity** | `http_client.py` (throttling, retries), `doh.py` (DNS-over-HTTPS for the API hosts), `gamma.py` (markets), `clob.py` (prices), `db.py` (all SQL access), `cli.py` (commands) |
| **Full vs. incremental** | Incremental by default. The first run has no watermark and therefore backfills `LOOKBACK_DAYS`. Only runs with an empty `window_start` set the watermark: until one of them succeeds, every incremental run backfills `LOOKBACK_DAYS` again. After that, an incremental run always continues at the watermark, however long ago it is, so a long pause leaves no gap. Closed markets do not change, so a full reload is never needed. |
| **Load window** | `ingest-markets` loads markets with `window_start ≤ closedTime < window_end`, paging newest-first by `closedTime` and stopping at the first page older than the window. If Gamma's query timeout stops the paging before `window_start`, the rest of the window is read in 7-day `endDate` slices and deduplicated by `market_id`. |
| **Idempotency** | `raw.markets` upserts on `market_id`; `raw.price_history` replaces one row per market; marts are rebuilt from staging. Running the same window twice gives the same tables. |
| **Price step** | Without a window: fetches every in-scope market that has **no price history yet**, plus markets whose history came back **empty** (up to 3 attempts, counted in `raw.price_history.fetch_attempts`). This is self-healing: a market that failed is retried by the next run. With a window: refetches all in-scope markets closed in that window. |
| **Failure behaviour** | HTTP 429/5xx: retries with exponential backoff inside the client (prices: up to 6, markets: up to 3, because a Gamma timeout is not transient and the `endDate` fallback takes over). One failing market is logged and skipped (`status = partial`); the task fails only if every market failed. Kestra retries the API tasks up to 3 times (exponential, 30 s → 5 min). `transform` and `dq_check` are not retried: a failed data-quality check is a data problem. **Incomplete answers:** if the `closedTime` listing ends (HTTP 200, no next cursor) before it reaches a market older than the window start, it is treated as truncated and the `endDate` fallback reads the rest of the window. An empty price history (CLOB answers HTTP 200 with no points) never replaces a non-empty one. |
| **Concurrency** | Kestra `concurrency.limit: 1` (queue): a long backfill and a scheduled run never write at the same time. |
| **Observability** | Every step writes a row to `raw.ingestion_log` (run id = Kestra execution id, window, fetched / loaded / failed counts). |

### Transformations and why they are needed

1. **`staging.stg_markets` (view)**: parses the JSON-encoded string fields (`outcomes`, `outcomePrices`, `clobTokenIds`), types the timestamps, derives `outcome` (1 = Yes, 0 = No, null = not a clean resolution), maps free-form tags to the controlled categories through `staging.tag_category` (priority crypto > economics > politics; no matching tag = `other`), and applies the scope rules from section 3. Each excluded market gets an `exclusion_reason` (`not_binary_yes_no`, `sports`, `out_of_scope_category`, `unclean_resolution`, `low_volume`, `open_less_than_30_days`, …).
2. **`staging.stg_price_history` (view)**: one row per market × price point, from the CLOB JSON array.
3. **`marts.fct_market_snapshot` (table)**: the core transformation for the use case. Calibration compares the **implied probability at a fixed time before the market's end** with the **outcome**, but every market has its own irregular price series. The snapshot aligns all markets to the same three horizons (30 / 7 / 1 days before `decision_time`, the earlier of the scheduled end and the close) and takes the **last price strictly before the horizon** (no look-ahead). `decision_time` matters: `closedTime` alone is often weeks after the event, when the price already shows the result. Prices more than 3 days older than the horizon count as missing (illiquid market), and that market × horizon row is left out. The prob bucket (10% steps) and the squared error are precomputed for the summary.
4. **`marts.mart_calibration_summary` (view)**: market count, mean implied probability, observed frequency, calibration gap and Brier score per category × horizon × bucket, plus pooled `category = 'all'` rows. It directly answers the analyst questions in section 1.
5. **Data-quality gate (write-audit-publish)**: `transform` rebuilds the marts and runs the checks in `marts.dq_results` in **one transaction**. It commits only if every `error` check has 0 failing rows. If one fails, the transaction is rolled back: the analyst keeps the last good marts, `raw.ingestion_log` gets a `failed` transform row with the failing checks, and the execution stops. `dq_check` then reports all checks (`PASS` / `WARN`) on the published marts.

---

## 8. Project plan / backlog

| Week | Milestone | Tasks | Status |
|---|---|---|---|
| 3 (01.10) | **Initial pitch** | README, use case, data-source analysis, Architecture v0.1, backlog | ✅ |
| 4 | | Python ingestion for Gamma + CLOB, PostgreSQL schema, Docker Compose | ✅ |
| 5 | | Kestra flow: schedule, retries, backfill by date parameter | ✅ |
| 6 (22.10) | **Midterm submission** | First transformation (`fct_market_snapshot` in Postgres), Architecture v0.2, setup and verification docs | ✅ |
| 8–10 | | Terraform (GCS, BigQuery, service account), cloud ingestion direct to GCS | ✅ |
| 11 | | BigQuery external tables, partitioning and clustering | ✅ |
| 12 | | ~~dbt models~~ → BigQuery SQL with write-audit-publish (see [section 6](../../README.md#changes-from-v02-to-v10-final)), `dim_market`, `fct_price_daily` | ✅ (changed) |
| 13 (10.12) | **Final submission** | Data-quality checks, safe reruns, final architecture, verification queries, known limitations | ✅ |

---

## 9. Anticipated challenges

- Correctly determining the **resolved outcome** and handling disputed or voided markets
- Choosing a **consistent close timestamp** for horizon calculation
- **Sparse prices** for low-liquidity markets at the 30-day horizon
- **Category mapping** from free-form tags
- **Rate limits** during the initial backfill (one price-history request per market)
- **Sample size:** the calibration buckets need enough markets per category × horizon to be meaningful

---

## Midterm reference run (local flow)

![Successful 30-day backfill in Kestra (2026-10-24): ingest_markets 4m 11s, ingest_prices 3m 13s, transform 1.7s, dq_check 1.5s, total 7m 28s](../screenshots/kestra-execution.png)

*Reference run, 2026-10-24: first execution (30-day backfill), all 4 tasks succeeded in 7 m 28 s. Task order top to bottom: `ingest_markets`, `ingest_prices`, `transform`, `dq_check`.*

---

## Correction of the horizon reference (final review)

**Correction during the final review.** The horizons are measured from `decision_time` = the scheduled end (`endDate`) or the close, whichever comes first. A first version measured them from `closedTime`. On Polymarket that is often weeks after the event: 420 of 720 politics markets closed more than 7 days after their end (e.g. elections that close after certification). 43 % of the 7-day and 50 % of the 1-day snapshots were then taken *after* the event, when the price already showed the result. That made calibration look much better than it is (1-day calibration error 0.033 instead of 0.075, politics 0.024 instead of 0.080). Now no snapshot lies after the scheduled end.
