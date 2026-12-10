# Development guide

The production pipeline (GCS + BigQuery) is set up and verified as described in the [README](README.md#7-setup-and-verification). This file covers what is only needed for development: the local PostgreSQL pipeline, running single steps, the tests, a demo of the data-quality gate and removing the cloud resources.

The local path runs the same image and the same CLI commands as production, with `STORAGE_BACKEND=postgres` (see [README section 4](README.md#4-architecture-v10-final), *Local development path*). It needs only Docker and no cloud account.

## 1. Run the local pipeline

1. Get the code ([README 7.2](README.md#72-get-the-code)) and start the stack: `docker compose up -d --build`. Wait ~30 seconds for Kestra.
2. In Kestra (http://localhost:8080, login as in [README 7.3](README.md#73-run-the-production-pipeline-on-google-cloud) step 6), execute the flow **`polymarket_pipeline`** with empty inputs.
   **Result:** the 30-day backfill; after approximately 6 minutes (up to 12 when Gamma needs the `endDate` fallback) all 4 tasks show `SUCCESS`. The local flow has no schedule.
3. Open `docker compose exec postgres psql -U polymarket -d polymarket` (or a SQL client on `localhost:5433`) and check the result:
   ```sql
   select step, status, records_loaded, finished_at from raw.ingestion_log order by log_id desc limit 4;  -- all success
   select count(*) as rows, count(distinct (market_id, horizon_days)) as distinct_keys
     from marts.fct_market_snapshot;                                                        -- ~2,800, both equal
   select * from marts.dq_results order by severity, check_name;                         -- every error check 0
   select * from marts.mart_calibration_summary where category = 'all' and horizon_days = 7 order by prob_bucket;
   ```

Reruns and backfills work as in production ([README 7.4](README.md#74-reruns-and-recovery)), with `window_start` and `window_end`.

## 2. Run single steps without Kestra

Every Kestra task is one CLI command in the image `deng-pipeline:latest`, so each step can run by hand:

```bash
# local (PostgreSQL)
docker compose run --rm pipeline python -m polymarket_pipeline ingest-markets --start 2026-12-01 --end 2026-12-03
docker compose run --rm pipeline python -m polymarket_pipeline ingest-prices  --start 2026-12-01 --end 2026-12-03
docker compose run --rm pipeline python -m polymarket_pipeline transform
docker compose run --rm pipeline python -m polymarket_pipeline dq-check

# production backend (GCS + BigQuery), same commands
docker compose --profile gcp run --rm pipeline-gcp python -m polymarket_pipeline transform
```

## 3. Run the tests

Run `docker compose run --rm test`.
**Result:** `43 passed`: 22 unit tests (5 check the GCP backend offline) and 21 SQL integration tests on a temporary PostgreSQL database. They cover the scope rules, no look-ahead, the staleness limit, the buckets, the data-quality gate, the volume and freshness checks, empty refetches, the `decision_time` horizons, idempotency, the retries and the watermark. GitHub Actions runs them on every push.

Without Docker, with Python 3.12 and a PostgreSQL server for the integration tests (they are skipped without one):

```bash
pip install -r ingestion/requirements-dev.txt
cd ingestion
TEST_PG_ADMIN_DSN="host=localhost port=5433 user=polymarket password=<PG_PASSWORD> dbname=postgres" python -m pytest
```

## 4. See the data-quality gate fail safely (production backend)

After the production setup ([README 7.3](README.md#73-run-the-production-pipeline-on-google-cloud)), upload a price outside [0, 1] and run `transform`:

```bash
M=$(bq query --use_legacy_sql=false --format=csv 'select market_id from marts.dim_market limit 1' | tail -1)
echo "{\"market_id\":\"$M\",\"token_id\":\"x\",\"run_id\":\"dq-test\",\"fetched_at\":\"2030-01-01 00:00:00+00:00\",\"point_count\":1,\"payload\":\"{\\\"history\\\":[{\\\"t\\\":1764000000,\\\"p\\\":1.5}]}\"}" > /tmp/bad.json
gcloud storage cp /tmp/bad.json "gs://<project-id>-polymarket-lake/raw/price_history/ingest_date=2030-01-01/dq-test.json"
docker compose --profile gcp run --rm pipeline-gcp python -m polymarket_pipeline transform
```
**Result:** `FAIL stg_price_in_0_1`, `FAIL price_daily_in_0_1`, `the marts were not changed`, exit code 1. Query 5 of [README 7.3](README.md#73-run-the-production-pipeline-on-google-cloud) step 8 and `max(built_at)` of `marts.fct_market_snapshot` do not change. Remove the test object again: `gcloud storage rm "gs://<project-id>-polymarket-lake/raw/price_history/ingest_date=2030-01-01/dq-test.json"`.

## 5. Reset the local data

```bash
docker compose down -v
```

This deletes the local PostgreSQL data and the Kestra history; the next local execution does the 30-day backfill again. GCS and BigQuery are not changed.

## 6. Remove the cloud resources

The bucket and the datasets are protected against accidental deletion (`force_destroy = false`, `delete_contents_on_destroy = false`), so a plain `terraform destroy` fails. Empty them first, then destroy. **This deletes all cloud data.**

```bash
gcloud storage rm -r "gs://<project-id>-polymarket-lake/**"
for d in raw staging marts; do bq rm -r -f -d "<project-id>:$d"; done
terraform -chdir=terraform destroy
```
