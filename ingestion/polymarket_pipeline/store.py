"""Storage backends. The CLI only talks to a Store, so the same commands run locally
(STORAGE_BACKEND=postgres: midterm stack, development, tests) and in production
(STORAGE_BACKEND=gcp: GCS data lake + BigQuery warehouse)."""

import logging
from contextlib import contextmanager
from datetime import datetime
from typing import Iterator, Protocol

from . import db
from .config import Settings

log = logging.getLogger(__name__)

DQResult = tuple[str, str, int]  # (check_name, severity, failing_rows)


class Store(Protocol):
    def ensure_schema(self) -> None: ...
    def markets_watermark(self) -> datetime | None: ...
    def save_markets(self, markets: list[dict]) -> int: ...
    def markets_needing_prices(
        self, start: datetime | None, end: datetime | None, max_empty_attempts: int
    ) -> list[tuple[str, str]]: ...
    def save_price_history(self, market_id: str, token_id: str, payload: dict) -> None: ...
    def log_run(self, **kwargs) -> None: ...
    def transform(self) -> tuple[list[DQResult], int | None]:
        """Rebuild the marts and publish them only if no error-level check fails.
        Returns the check results and the published snapshot row count (None = not published)."""
        ...
    def dq_results(self) -> list[DQResult]: ...


class _Unpublished(Exception):
    def __init__(self, results):
        self.results = results


class PostgresStore:
    def __init__(self, conn, settings: Settings):
        self.conn, self.settings = conn, settings

    def ensure_schema(self) -> None:
        db.ensure_schema(self.conn, self.settings)

    def markets_watermark(self):
        return db.markets_watermark(self.conn)

    def save_markets(self, markets):
        return db.upsert_markets(self.conn, markets, self.settings.run_id)

    def markets_needing_prices(self, start, end, max_empty_attempts):
        return db.markets_needing_prices(self.conn, start, end, max_empty_attempts)

    def save_price_history(self, market_id, token_id, payload):
        db.save_price_history(self.conn, market_id, token_id, payload, self.settings.run_id)

    def log_run(self, **kwargs):
        db.log_run(self.conn, run_id=self.settings.run_id, **kwargs)

    def transform(self):
        # One transaction: rebuild + checks. Rolled back if an error-level check fails, so
        # readers keep the last good marts.
        try:
            with self.conn.transaction():
                db.run_sql_files(self.conn, self.settings.sql_dir, db.TRANSFORM_FILES)
                results = db.dq_results(self.conn)
                if any(sev == "error" and n > 0 for _, sev, n in results):
                    raise _Unpublished(results)
                rows = self.conn.execute("select count(*) from marts.fct_market_snapshot").fetchone()[0]
        except _Unpublished as exc:
            return exc.results, None
        return results, rows

    def dq_results(self):
        return db.dq_results(self.conn)


@contextmanager
def open_store(settings: Settings) -> Iterator[Store]:
    if settings.storage_backend == "gcp":
        from .gcp import GcpStore  # google libraries are only imported when needed

        yield GcpStore(settings)
    elif settings.storage_backend == "postgres":
        with db.connect(settings) as conn:
            yield PostgresStore(conn, settings)
    else:
        raise SystemExit(f"Unknown STORAGE_BACKEND {settings.storage_backend!r} (use postgres or gcp)")
