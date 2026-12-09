"""Production backend: Google Cloud Storage data lake + BigQuery warehouse.

Ingestion writes the API responses straight to GCS (no local copy). BigQuery reads the lake
through external tables (raw), parses it in views (staging) and builds the curated tables
(marts) with write-audit-publish: candidate tables -> data-quality checks -> one transaction
that replaces the published tables. Credentials come from Application Default Credentials
(GOOGLE_APPLICATION_CREDENTIALS), normally a short-lived impersonation of the pipeline
service account; no key is stored in the repository or the image."""

import json
import logging
import re
from datetime import datetime, timezone

from google.cloud import bigquery, storage

from . import gamma
from .config import Settings

log = logging.getLogger(__name__)

SCHEMA_FILES = ("00_raw.sql", "10_staging.sql", "20_build.sql", "30_marts.sql")
DQ_FILE = "40_dq_checks.sql"
# Curated tables: build view in staging -> candidate table in staging -> published table in marts.
CURATED = ("dim_market", "fct_market_snapshot", "fct_price_daily")
RAW_PREFIXES = ("raw/markets", "raw/price_history")
_SAFE_NAME = re.compile(r"[^A-Za-z0-9_.=-]")


def _ts(value: datetime | None) -> str | None:
    # Format BigQuery's JSON reader accepts for TIMESTAMP columns.
    return value.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f+00:00") if value else None


class GcpStore:
    def __init__(self, settings: Settings):
        if not settings.gcp_project or not settings.gcs_bucket:
            raise SystemExit("STORAGE_BACKEND=gcp needs GCP_PROJECT and GCS_BUCKET (see README 10.11)")
        self.settings = settings
        self.project = settings.gcp_project
        self.bq = bigquery.Client(project=self.project, location=settings.bq_location)
        self.bucket = storage.Client(project=self.project).bucket(settings.gcs_bucket)
        self.sql_dir = settings.sql_dir / "bigquery"
        self.run_id = _SAFE_NAME.sub("_", settings.run_id)

    # ------------------------------------------------------------------ helpers ----
    def _sql(self, name: str, **extra: str) -> str:
        text = (self.sql_dir / name).read_text()
        for key, value in {"project": self.project, "bucket": self.settings.gcs_bucket, **extra}.items():
            text = text.replace("${" + key + "}", value)
        return text

    def _query(self, sql: str, params: list | None = None):
        config = bigquery.QueryJobConfig(query_parameters=params or [],
                                         maximum_bytes_billed=self.settings.bq_max_bytes_billed)
        job = self.bq.query(sql, job_config=config)
        return list(job.result())

    def _object_name(self, now: datetime) -> str:
        # Run id + write time: every write is a new object, so nothing in the lake is ever
        # overwritten - not by a Kestra retry (same execution id) and not by two manual runs
        # (RUN_ID defaults to "manual"). Staging keeps the latest (non-empty) record.
        return f"{self.run_id}__{now.strftime('%Y%m%dT%H%M%S%fZ')}"

    def _table(self, dataset: str, name: str) -> str:
        return f"`{self.project}.{dataset}.{name}`"

    # ------------------------------------------------------------------- schema ----
    def ensure_schema(self) -> None:
        # External tables need at least one object under their prefix; an empty file adds no rows.
        for prefix in RAW_PREFIXES:
            blob = self.bucket.blob(f"{prefix}/ingest_date=1970-01-01/_init.jsonl")
            if not blob.exists():
                blob.upload_from_string(b"", content_type="application/x-ndjson")
        self._query(self._sql("00_raw.sql"))
        self._query(
            f"CREATE OR REPLACE TABLE {self._table('staging', 'scope_settings')} AS "
            "SELECT @min_volume_usd AS min_volume_usd, @min_days_open AS min_days_open, "
            "CURRENT_TIMESTAMP() AS updated_at",
            [
                bigquery.ScalarQueryParameter("min_volume_usd", "FLOAT64", self.settings.min_volume_usd),
                bigquery.ScalarQueryParameter("min_days_open", "FLOAT64", float(self.settings.min_days_open)),
            ],
        )
        for name in SCHEMA_FILES[1:]:
            log.info("Applying bigquery/%s", name)
            self._query(self._sql(name))
        # The checks on the published tables, queryable like marts.dq_results in PostgreSQL.
        self._query(f"CREATE OR REPLACE VIEW {self._table('marts', 'dq_results')} "
                    "OPTIONS (description = 'Data-quality checks on the published marts') AS\n"
                    + self._dq_sql("marts"))

    # ---------------------------------------------------------------- ingestion ----
    def markets_watermark(self) -> datetime | None:
        rows = self._query(
            f"SELECT MAX(window_end) AS wm FROM {self._table('raw', 'ingestion_log')} "
            "WHERE step = 'markets' AND status = 'success' AND incremental"
        )
        return rows[0]["wm"]

    def save_markets(self, markets: list[dict]) -> int:
        """One new NDJSON object per call (append-only lake)."""
        now = datetime.now(timezone.utc)
        lines = [
            json.dumps({
                "market_id": str(m["id"]),
                "closed_time": _ts(gamma.parse_ts(m.get("closedTime"))),
                "run_id": self.settings.run_id,
                "ingested_at": _ts(now),
                "payload": json.dumps(m, separators=(",", ":")),
            })
            for m in markets
        ]
        path = f"raw/markets/ingest_date={now.date().isoformat()}/{self._object_name(now)}.jsonl"
        self.bucket.blob(path).upload_from_string("\n".join(lines) + "\n", content_type="application/x-ndjson")
        log.info("Wrote %d market(s) to gs://%s/%s", len(lines), self.bucket.name, path)
        return len(lines)

    def markets_needing_prices(self, start, end, max_empty_attempts):
        markets = self._table("staging", "stg_markets")
        if start is None:
            sql = f"""
                SELECT s.market_id, s.yes_token_id
                  FROM {markets} s
                  LEFT JOIN {self._table('staging', 'stg_price_fetches')} f USING (market_id)
                 WHERE s.in_scope
                   AND (f.market_id IS NULL OR (f.point_count = 0 AND f.fetch_attempts < @max_attempts))
                 ORDER BY s.closed_time DESC"""
            params = [bigquery.ScalarQueryParameter("max_attempts", "INT64", max_empty_attempts)]
        else:
            sql = f"""
                SELECT market_id, yes_token_id FROM {markets}
                 WHERE in_scope AND closed_time >= @start AND closed_time < @end
                 ORDER BY closed_time DESC"""
            params = [bigquery.ScalarQueryParameter("start", "TIMESTAMP", start),
                      bigquery.ScalarQueryParameter("end", "TIMESTAMP", end)]
        return [(r["market_id"], r["yes_token_id"]) for r in self._query(sql, params)]

    def save_price_history(self, market_id: str, token_id: str, payload: dict) -> None:
        now = datetime.now(timezone.utc)
        record = {
            "market_id": market_id,
            "token_id": token_id,
            "run_id": self.settings.run_id,
            "fetched_at": _ts(now),
            "point_count": len(payload.get("history") or []),
            "payload": json.dumps(payload, separators=(",", ":")),
        }
        path = (f"raw/price_history/ingest_date={now.date().isoformat()}/"
                f"{_SAFE_NAME.sub('_', market_id)}__{self._object_name(now)}.json")
        self.bucket.blob(path).upload_from_string(json.dumps(record) + "\n", content_type="application/x-ndjson")

    def log_run(self, *, step, status, started_at, window_start=None, window_end=None, incremental=False,
                fetched=0, loaded=0, failed=0, message=None) -> None:
        P = bigquery.ScalarQueryParameter
        self._query(
            f"""INSERT INTO {self._table('raw', 'ingestion_log')}
                (run_id, step, status, window_start, window_end, incremental, records_fetched,
                 records_loaded, records_failed, message, started_at, finished_at)
                VALUES (@run_id, @step, @status, @ws, @we, @inc, @fetched, @loaded, @failed, @msg,
                        @started, CURRENT_TIMESTAMP())""",
            [P("run_id", "STRING", self.settings.run_id), P("step", "STRING", step), P("status", "STRING", status),
             P("ws", "TIMESTAMP", window_start), P("we", "TIMESTAMP", window_end), P("inc", "BOOL", incremental),
             P("fetched", "INT64", fetched), P("loaded", "INT64", loaded), P("failed", "INT64", failed),
             P("msg", "STRING", message), P("started", "TIMESTAMP", started_at)],
        )

    # ----------------------------------------------------------- transformation ----
    def _dq_sql(self, dataset: str, prefix: str = "") -> str:
        tables = {key: self._table(dataset, prefix + name)
                  for key, name in (("dim", "dim_market"), ("fct", "fct_market_snapshot"), ("price", "fct_price_daily"))}
        return self._sql(DQ_FILE, **tables)

    def _dq(self, dataset: str, prefix: str = "") -> list[tuple[str, str, int]]:
        rows = self._query(self._dq_sql(dataset, prefix) + "\nORDER BY severity, check_name")
        return [(r["check_name"], r["severity"], r["failing_rows"]) for r in rows]

    def transform(self):
        # Write: materialise every build view into a candidate table (same partitioning and
        # clustering as the published table, copied from it).
        for name in CURATED:
            published = self.bq.get_table(f"{self.project}.marts.{name}")
            options = []
            if published.time_partitioning and published.time_partitioning.field:
                field = published.time_partitioning.field
                options.append(f"PARTITION BY DATE_TRUNC({field}, MONTH)")
            if published.clustering_fields:
                options.append("CLUSTER BY " + ", ".join(published.clustering_fields))
            log.info("Building candidate staging.candidate_%s", name)
            self._query(
                f"CREATE OR REPLACE TABLE {self._table('staging', 'candidate_' + name)} {' '.join(options)} "
                f"AS SELECT * FROM {self._table('staging', 'build_' + name)}"
            )
        # Audit: the checks run on the candidates; the published marts are untouched so far.
        results = self._dq("staging", "candidate_")
        if any(sev == "error" and n > 0 for _, sev, n in results):
            return results, None  # candidates stay in staging for inspection
        # Publish: replace all curated tables in one transaction (all or nothing).
        statements = []
        for name in CURATED:
            cols = ", ".join(f"`{f.name}`" for f in self.bq.get_table(f"{self.project}.staging.build_{name}").schema)
            statements.append(f"DELETE FROM {self._table('marts', name)} WHERE TRUE;")
            statements.append(f"INSERT INTO {self._table('marts', name)} ({cols}) "
                              f"SELECT {cols} FROM {self._table('staging', 'candidate_' + name)};")
        self._query("BEGIN TRANSACTION;\n" + "\n".join(statements) + "\nCOMMIT TRANSACTION;")
        rows = self._query(f"SELECT COUNT(*) AS n FROM {self._table('marts', 'fct_market_snapshot')}")[0]["n"]
        return results, rows

    def dq_results(self):
        return self._dq("marts")
