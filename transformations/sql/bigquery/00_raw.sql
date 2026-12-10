-- BigQuery raw layer. ${project} and ${bucket} are filled in by the pipeline (gcp.py).
-- Applied by every pipeline command; every statement is idempotent.
--
-- The lake (GCS) is the system of record. It is append-only: every write creates a new object
--   gs://${bucket}/raw/markets/ingest_date=YYYY-MM-DD/<run_id>__<write_ts>.jsonl              (one line per market)
--   gs://${bucket}/raw/price_history/ingest_date=YYYY-MM-DD/<market_id>__<run_id>__<write_ts>.json
-- The write timestamp makes every name unique, so nothing is ever overwritten (not by a Kestra
-- retry of the same execution, not by two manual runs). Retries and reruns therefore add
-- objects; the staging views keep the latest (non-empty) record per market.
-- The two tables below are external tables: BigQuery reads the lake directly, nothing is copied.

-- One row per market record written to the lake (several rows per market across runs).
CREATE OR REPLACE EXTERNAL TABLE `${project}.raw.markets` (
    market_id   STRING,
    closed_time TIMESTAMP,   -- Gamma closedTime, parsed by the pipeline
    run_id      STRING,      -- orchestrator execution that wrote the record
    ingested_at TIMESTAMP,
    payload     STRING       -- unchanged Gamma /markets record (JSON text)
)
WITH PARTITION COLUMNS (ingest_date DATE)
OPTIONS (
    format = 'NEWLINE_DELIMITED_JSON',
    uris = ['gs://${bucket}/raw/markets/*'],
    hive_partition_uri_prefix = 'gs://${bucket}/raw/markets',
    description = 'Gamma market records in the GCS lake (append-only, latest per market in staging.stg_markets)'
);

-- One row per price-history fetch (one market, one run).
CREATE OR REPLACE EXTERNAL TABLE `${project}.raw.price_history` (
    market_id   STRING,
    token_id    STRING,
    run_id      STRING,
    fetched_at  TIMESTAMP,
    point_count INT64,
    payload     STRING       -- unchanged CLOB /prices-history response (JSON text)
)
WITH PARTITION COLUMNS (ingest_date DATE)
OPTIONS (
    format = 'NEWLINE_DELIMITED_JSON',
    uris = ['gs://${bucket}/raw/price_history/*'],
    hive_partition_uri_prefix = 'gs://${bucket}/raw/price_history',
    description = 'CLOB Yes-token price histories in the GCS lake, one object per fetch'
);

-- One row per pipeline step execution; also provides the incremental watermark.
CREATE TABLE IF NOT EXISTS `${project}.raw.ingestion_log` (
    run_id          STRING    NOT NULL,
    step            STRING    NOT NULL,   -- markets | prices | transform | dq_check
    status          STRING    NOT NULL,   -- success | partial | failed
    window_start    TIMESTAMP,
    window_end      TIMESTAMP,
    incremental     BOOL      NOT NULL,   -- only these market windows move the watermark
    records_fetched INT64,
    records_loaded  INT64,
    records_failed  INT64,
    message         STRING,
    started_at      TIMESTAMP NOT NULL,
    finished_at     TIMESTAMP NOT NULL
)
PARTITION BY TIMESTAMP_TRUNC(started_at, MONTH)
OPTIONS (description = 'Pipeline run log and incremental watermark');
