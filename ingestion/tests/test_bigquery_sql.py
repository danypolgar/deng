"""Offline checks of the BigQuery SQL (no GCP needed). The BigQuery SQL itself runs against
a real project in the end-to-end verification (README 10.11)."""

import re
from pathlib import Path

from polymarket_pipeline import gcp
from polymarket_pipeline.config import Settings

SQL = Path(__file__).resolve().parents[2] / "transformations" / "sql"
if not SQL.exists():  # inside the image: /app/sql
    SQL = Settings().sql_dir
TAG = re.compile(r"\('([^']+)', '([^']+)', (\d+)\)")


def _tags(text: str) -> set[tuple[str, str, str]]:
    return set(TAG.findall(text))


def test_tag_map_is_the_same_in_postgres_and_bigquery():
    pg = (SQL / "10_staging.sql").read_text().split("insert into staging.tag_category")[1].split("on conflict")[0]
    bq = (SQL / "bigquery" / "10_staging.sql").read_text().split("tag_category")[1].split("]")[0]
    assert _tags(pg) and _tags(pg) == _tags(bq)


def test_every_placeholder_is_filled_in():
    store = gcp.GcpStore.__new__(gcp.GcpStore)  # no GCP clients needed to render SQL
    store.project, store.sql_dir = "proj", SQL / "bigquery"
    store.settings = Settings(gcs_bucket="bucket")
    for name in gcp.SCHEMA_FILES:
        assert "${" not in store._sql(name), name
    dq = store._sql(gcp.DQ_FILE, dim="d", fct="f", price="p")
    assert "${" not in dq


def test_every_curated_table_has_build_view_published_table_and_checks():
    build = (SQL / "bigquery" / "20_build.sql").read_text()
    marts = (SQL / "bigquery" / "30_marts.sql").read_text()
    for name in gcp.CURATED:
        assert f"staging.build_{name}`" in build
        assert f"marts.{name}`" in marts


def test_lake_object_names_are_safe():
    assert gcp._SAFE_NAME.sub("_", "4Xy/../a b") == "4Xy_.._a_b"


class _FakeBucket:
    name = "bucket"

    def __init__(self):
        self.objects = {}

    def blob(self, path):
        bucket = self

        class Blob:
            def upload_from_string(self, data, content_type=None):
                bucket.objects[path] = data
        return Blob()


def test_lake_writes_never_overwrite():
    # Two manual runs (same default RUN_ID) and a retry must each add new objects.
    store = gcp.GcpStore.__new__(gcp.GcpStore)
    store.settings, store.run_id, store.bucket = Settings(run_id="manual"), "manual", _FakeBucket()
    market = {"id": "1", "closedTime": "2026-12-01 12:00:00+00"}
    store.save_markets([market])
    store.save_markets([market])
    store.save_price_history("1", "tok", {"history": [{"t": 1, "p": 0.5}]})
    store.save_price_history("1", "tok", {"history": []})
    names = list(store.bucket.objects)
    assert len(names) == 4 and len(set(names)) == 4
    assert sum(n.startswith("raw/markets/ingest_date=") and n.endswith(".jsonl") for n in names) == 2
    assert sum(n.startswith("raw/price_history/ingest_date=") and "/1__manual__" in n for n in names) == 2
