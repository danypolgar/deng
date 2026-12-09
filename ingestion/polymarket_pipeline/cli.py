import argparse
import logging
import sys
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from urllib.parse import urlparse

from . import clob, doh, gamma
from .config import Settings
from .http_client import ThrottledSession
from .store import open_store

log = logging.getLogger("polymarket_pipeline")


def _parse_cli_ts(value: str) -> datetime | None:

    if not value or not value.strip():
        return None
    return gamma.parse_ts(value if "T" in value or " " in value else f"{value}T00:00:00Z")


def resolve_window(
    start: datetime | None, end: datetime | None, watermark: datetime | None, settings: Settings
) -> tuple[datetime, datetime]:

    now = datetime.now(timezone.utc)
    end = min(end or now, now)
    if start is None:
        lookback_start = now - timedelta(days=settings.lookback_days)
        if watermark is None:
            start = lookback_start  # first run: backfill LOOKBACK_DAYS
        else:
            # Always continue at the watermark, even after a long pause. Capping the start at
            # LOOKBACK_DAYS would silently skip the markets that closed in between.
            start = watermark - timedelta(minutes=settings.overlap_minutes)
            if start < lookback_start:
                log.warning("Last successful run ended %s, more than %d days ago: catching up the whole gap "
                            "(slower, uses the endDate fallback)", watermark.isoformat(), settings.lookback_days)
    if start >= end:
        raise SystemExit(f"Invalid window: start {start.isoformat()} is not before end {end.isoformat()}")
    return start, end


def cmd_init_db(settings: Settings, _args) -> int:
    with open_store(settings) as store:
        store.ensure_schema()
    log.info("Schema is up to date (%s)", settings.storage_backend)
    return 0


def cmd_ingest_markets(settings: Settings, args) -> int:
    started = datetime.now(timezone.utc)
    # Fewer HTTP-level retries than the default: Gamma's query timeouts are not transient, and
    # iter_closed_markets switches to its endDate fallback instead.
    session = ThrottledSession(settings.request_interval_seconds, max_retries=3)
    # Only runs whose window starts at the watermark move it. A manual window (rerun or
    # backfill) must not, or a later incremental run would skip the time before it.
    explicit_start = _parse_cli_ts(args.start)
    incremental = explicit_start is None
    with open_store(settings) as store:
        store.ensure_schema()
        start, end = resolve_window(explicit_start, _parse_cli_ts(args.end), store.markets_watermark(), settings)
        log.info("Ingesting markets closed in [%s, %s)", start.isoformat(), end.isoformat())
        try:
            markets = list(
                gamma.iter_closed_markets(
                    session, settings.gamma_base_url, start, end, settings.min_volume_usd, settings.min_days_open
                )
            )
            loaded = store.save_markets(markets) if markets else 0
        except Exception as exc:
            store.log_run(step="markets", status="failed", started_at=started,
                          window_start=start, window_end=end, incremental=incremental, message=str(exc)[:1000])
            raise
        store.log_run(step="markets", status="success", started_at=started,
                      window_start=start, window_end=end, incremental=incremental,
                      fetched=len(markets), loaded=loaded)
    log.info("Loaded %d market(s) into raw.markets (%s)", loaded, settings.storage_backend)
    return 0


def cmd_ingest_prices(settings: Settings, args) -> int:
    started = datetime.now(timezone.utc)
    session = ThrottledSession(settings.request_interval_seconds)
    start, end = _parse_cli_ts(args.start), _parse_cli_ts(args.end)
    if start is not None:
        end = end or datetime.now(timezone.utc)

    with open_store(settings) as store:
        store.ensure_schema()
        todo = store.markets_needing_prices(start, end, settings.max_empty_history_attempts)
        if args.limit:
            todo = todo[: args.limit]
        log.info("Fetching price history for %d market(s)", len(todo))

        loaded, failed = 0, 0
        with ThreadPoolExecutor(max_workers=settings.clob_workers) as pool:
            futures = {
                pool.submit(clob.fetch_price_history, session, settings.clob_base_url, token_id): (market_id, token_id)
                for market_id, token_id in todo
            }
            for i, future in enumerate(as_completed(futures), start=1):
                market_id, token_id = futures[future]
                try:
                    store.save_price_history(market_id, token_id, future.result())
                    loaded += 1
                except Exception as exc:  # one bad market must not block the batch
                    failed += 1
                    log.warning("Price history failed for market %s: %s", market_id, exc)
                if i % 100 == 0:
                    log.info("Progress: %d/%d", i, len(todo))

        status = "success" if failed == 0 else ("failed" if loaded == 0 else "partial")
        store.log_run(step="prices", status=status, started_at=started,
                      window_start=start, window_end=end, fetched=len(todo), loaded=loaded, failed=failed)
    log.info("Price history: %d loaded, %d failed", loaded, failed)
    return 1 if failed and not loaded else 0


def _report_dq(results: list[tuple[str, str, int]]) -> list[str]:
    for name, severity, failing in results:
        outcome = "PASS" if failing == 0 else ("FAIL" if severity == "error" else "WARN")
        log.info("%-4s %-40s %-5s failing_rows=%d", outcome, name, severity, failing)
    return [name for name, severity, failing in results if severity == "error" and failing > 0]


def cmd_transform(settings: Settings, _args) -> int:
    started = datetime.now(timezone.utc)
    with open_store(settings) as store:
        store.ensure_schema()
        results, rows = store.transform()
        errors = _report_dq(results)
        if rows is None:
            log.error("Data-quality checks failed (%s); the marts were not changed", ", ".join(errors))
            store.log_run(step="transform", status="failed", started_at=started,
                          message=f"dq failed: {', '.join(errors)}"[:1000])
            return 1
        store.log_run(step="transform", status="success", started_at=started, loaded=rows)
    log.info("marts.fct_market_snapshot rebuilt with %d row(s)", rows)
    return 0


def cmd_dq_check(settings: Settings, _args) -> int:
    started = datetime.now(timezone.utc)
    with open_store(settings) as store:
        errors = _report_dq(store.dq_results())
        store.log_run(step="dq_check", status="failed" if errors else "success",
                      started_at=started, failed=len(errors), message=", ".join(errors) or None)
    return 1 if errors else 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="polymarket_pipeline", description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("init-db", help="create schemas, raw tables and staging views (Postgres or GCS/BigQuery)").set_defaults(func=cmd_init_db)

    p = sub.add_parser("ingest-markets", help="load closed markets into raw.markets")
    p.add_argument("--start", default="", help="window start (ISO, inclusive); empty = incremental from watermark")
    p.add_argument("--end", default="", help="window end (ISO, exclusive); empty = now")
    p.set_defaults(func=cmd_ingest_markets)

    p = sub.add_parser("ingest-prices", help="load price history into raw.price_history")
    p.add_argument("--start", default="", help="refetch in-scope markets closed from here (ISO); empty = only missing")
    p.add_argument("--end", default="", help="window end (ISO, exclusive); empty = now")
    p.add_argument("--limit", type=int, default=0, help="fetch at most N markets (0 = no limit)")
    p.set_defaults(func=cmd_ingest_prices)

    sub.add_parser("transform", help="rebuild staging views and marts").set_defaults(func=cmd_transform)
    sub.add_parser("dq-check", help="run data-quality checks").set_defaults(func=cmd_dq_check)
    return parser


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s", stream=sys.stdout)
    args = build_parser().parse_args(argv)
    settings = Settings()
    if settings.doh_url:
        hosts = {urlparse(u).hostname for u in (settings.gamma_base_url, settings.clob_base_url)}
        doh.install({h.lower() for h in hosts if h}, settings.doh_url)
    return args.func(settings, args)


if __name__ == "__main__":
    sys.exit(main())
