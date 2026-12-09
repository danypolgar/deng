import os
from dataclasses import dataclass, field
from pathlib import Path

_DEFAULT_SQL_DIR = Path(__file__).resolve().parents[2] / "transformations" / "sql"


def _env(name: str, default: str) -> str:
    value = os.environ.get(name, "").strip()
    return value or default


@dataclass(frozen=True)
class Settings:

    pg_host: str = field(default_factory=lambda: _env("PG_HOST", "localhost"))
    pg_port: int = field(default_factory=lambda: int(_env("PG_PORT", "5432")))
    pg_database: str = field(default_factory=lambda: _env("PG_DATABASE", "polymarket"))
    pg_user: str = field(default_factory=lambda: _env("PG_USER", "polymarket"))
    pg_password: str = field(default_factory=lambda: _env("PG_PASSWORD", ""))

    # postgres = local stack (development, tests); gcp = GCS data lake + BigQuery (production)
    storage_backend: str = field(default_factory=lambda: _env("STORAGE_BACKEND", "postgres").lower())
    gcp_project: str = field(default_factory=lambda: _env("GCP_PROJECT", ""))
    gcs_bucket: str = field(default_factory=lambda: _env("GCS_BUCKET", ""))
    bq_location: str = field(default_factory=lambda: _env("BQ_LOCATION", "europe-west6"))
    # Cost guard: BigQuery refuses (and does not bill) any query that would bill more than this.
    # One query reads at most the whole lake (~83 MB after the 30-day backfill), so 10 GiB leaves
    # room for years of data but stops a runaway query (~USD 0.06 at on-demand prices).
    bq_max_bytes_billed: int = field(default_factory=lambda: int(_env("BQ_MAX_BYTES_BILLED", str(10 * 1024**3))))

    gamma_base_url: str = field(default_factory=lambda: _env("GAMMA_BASE_URL", "https://gamma-api.polymarket.com"))
    clob_base_url: str = field(default_factory=lambda: _env("CLOB_BASE_URL", "https://clob.polymarket.com"))
    # Minimum gap between two API requests, shared by all workers. Measured 2026-12-09: 0.05 gives
    # ~13 req/s on CLOB (0 errors; 49 req/s unthrottled also gave no 429). Polymarket documents
    # 15,000 requests / 10 s globally; 0.05 stays far below that.
    request_interval_seconds: float = field(
        default_factory=lambda: float(_env("REQUEST_INTERVAL_SECONDS", "0.05"))
    )
    clob_workers: int = field(default_factory=lambda: int(_env("CLOB_WORKERS", "4")))

    # DNS-over-HTTPS for the API hosts (works around Swiss ISP DNS blocks). Empty DOH_URL = off.
    doh_url: str = field(default_factory=lambda: os.environ.get("DOH_URL", "https://1.1.1.1/dns-query").strip())

    lookback_days: int = field(default_factory=lambda: int(_env("LOOKBACK_DAYS", "30")))
    overlap_minutes: int = field(default_factory=lambda: int(_env("OVERLAP_MINUTES", "15")))

    # Scope thresholds. Single source of truth: ensure_schema() writes them into
    # staging.scope_settings, which staging.stg_markets reads. The Gamma pre-filter uses the
    # same values. Constants on purpose: every task must see the same values.
    min_volume_usd: float = 10_000
    min_days_open: int = 30

    # An in-scope market whose CLOB history comes back empty is fetched again by later
    # runs until it has been tried this many times.
    max_empty_history_attempts: int = 3

    sql_dir: Path = field(default_factory=lambda: Path(_env("SQL_DIR", str(_DEFAULT_SQL_DIR))))
    run_id: str = field(default_factory=lambda: _env("RUN_ID", "manual"))

    @property
    def pg_dsn(self) -> str:
        return (
            f"host={self.pg_host} port={self.pg_port} dbname={self.pg_database} "
            f"user={self.pg_user} password={self.pg_password}"
        )
