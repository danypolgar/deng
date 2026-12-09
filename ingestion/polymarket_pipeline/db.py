
import logging
from datetime import datetime
from pathlib import Path

import psycopg
from psycopg.types.json import Jsonb

from .config import Settings

log = logging.getLogger(__name__)


SCHEMA_FILES = ("00_raw.sql", "10_staging.sql")
TRANSFORM_FILES = ("20_fct_market_snapshot.sql", "30_mart_calibration_summary.sql", "40_dq_checks.sql")


def connect(settings: Settings) -> psycopg.Connection:
    return psycopg.connect(settings.pg_dsn, autocommit=True)


def run_sql_files(conn: psycopg.Connection, sql_dir: Path, files: tuple[str, ...]) -> None:
    with conn.transaction():
        for name in files:
            log.info("Applying %s", name)
            conn.execute((sql_dir / name).read_text())


def ensure_schema(conn: psycopg.Connection, settings: Settings) -> None:
    with conn.transaction():
        run_sql_files(conn, settings.sql_dir, SCHEMA_FILES)
        write_scope_settings(conn, settings)


def write_scope_settings(conn: psycopg.Connection, settings: Settings) -> None:
    """Copy the scope thresholds from Settings into the table that staging.stg_markets reads."""
    conn.execute(
        """
        insert into staging.scope_settings (id, min_volume_usd, min_days_open, updated_at)
        values (true, %s, %s, now())
        on conflict (id) do update
           set min_volume_usd = excluded.min_volume_usd,
               min_days_open  = excluded.min_days_open,
               updated_at     = excluded.updated_at
         where (staging.scope_settings.min_volume_usd, staging.scope_settings.min_days_open)
               is distinct from (excluded.min_volume_usd, excluded.min_days_open)
        """,
        (settings.min_volume_usd, settings.min_days_open),
    )


def upsert_markets(conn: psycopg.Connection, markets: list[dict], run_id: str) -> int:
    rows = [(str(m["id"]), m.get("closedTime"), Jsonb(m), run_id) for m in markets]
    with conn.transaction(), conn.cursor() as cur:
        cur.executemany(
            """
            insert into raw.markets (market_id, closed_time, payload, run_id, ingested_at)
            values (%s, %s::timestamptz, %s, %s, now())
            on conflict (market_id) do update
               set closed_time = excluded.closed_time,
                   payload     = excluded.payload,
                   run_id      = excluded.run_id,
                   ingested_at = excluded.ingested_at
            """,
            rows,
        )
    return len(rows)


def markets_needing_prices(
    conn: psycopg.Connection,
    window_start: datetime | None,
    window_end: datetime | None,
    max_empty_attempts: int = 3,
) -> list[tuple[str, str]]:
    if window_start is None:
        # Markets without a history, plus markets whose history came back empty and that
        # have not used up their attempts yet (an empty answer is often a temporary gap).
        query = """
            select s.market_id, s.yes_token_id
              from staging.stg_markets s
              left join raw.price_history p on p.market_id = s.market_id
             where s.in_scope
               and (p.market_id is null
                    or (p.point_count = 0 and p.fetch_attempts < %s))
             order by s.closed_time desc
        """
        params = (max_empty_attempts,)
    else:
        query = """
            select s.market_id, s.yes_token_id
              from staging.stg_markets s
             where s.in_scope and s.closed_time >= %s and s.closed_time < %s
             order by s.closed_time desc
        """
        params = (window_start, window_end)
    return conn.execute(query, params).fetchall()


# CLOB sometimes answers an empty history with HTTP 200. A refetch (e.g. a rerun of a window)
# must never replace a non-empty history with an empty one; the attempt is still counted.
_KEEP_OLD_HISTORY = "excluded.point_count = 0 and raw.price_history.point_count > 0"
_PRICE_HISTORY_UPSERT = f"""
    insert into raw.price_history (market_id, token_id, payload, point_count, run_id, ingested_at, fetch_attempts)
    values (%s, %s, %s, %s, %s, now(), 1)
    on conflict (market_id) do update
       set {", ".join(f"{c} = case when {_KEEP_OLD_HISTORY} then raw.price_history.{c} else excluded.{c} end"
                     for c in ("token_id", "payload", "point_count", "run_id", "ingested_at"))},
           fetch_attempts = raw.price_history.fetch_attempts + 1
"""


def save_price_history(conn: psycopg.Connection, market_id: str, token_id: str, payload: dict, run_id: str) -> None:
    points = len(payload.get("history") or [])
    with conn.transaction():
        conn.execute(_PRICE_HISTORY_UPSERT, (market_id, token_id, Jsonb(payload), points, run_id))


def dq_results(conn: psycopg.Connection) -> list[tuple[str, str, int]]:
    """(check_name, severity, failing_rows) for every data-quality check."""
    return conn.execute(
        "select check_name, severity, failing_rows from marts.dq_results order by severity, check_name"
    ).fetchall()


def markets_watermark(conn: psycopg.Connection) -> datetime | None:
    row = conn.execute(
        "select max(window_end) from raw.ingestion_log"
        " where step = 'markets' and status = 'success' and incremental"
    ).fetchone()
    return row[0]


def log_run(
    conn: psycopg.Connection,
    *,
    run_id: str,
    step: str,
    status: str,
    started_at: datetime,
    window_start: datetime | None = None,
    window_end: datetime | None = None,
    incremental: bool = False,
    fetched: int = 0,
    loaded: int = 0,
    failed: int = 0,
    message: str | None = None,
) -> None:
    with conn.transaction():
        conn.execute(
            """
            insert into raw.ingestion_log
                (run_id, step, status, window_start, window_end, incremental,
                 records_fetched, records_loaded, records_failed, message, started_at, finished_at)
            values (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, now())
            """,
            (run_id, step, status, window_start, window_end, incremental, fetched, loaded, failed, message,
             started_at),
        )
