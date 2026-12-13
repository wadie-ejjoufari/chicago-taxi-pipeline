from __future__ import annotations

import io
import json
import logging
from collections.abc import Sequence
from datetime import date, timedelta
from decimal import Decimal

import psycopg2
import pyarrow.parquet as pq
from psycopg2.extensions import connection as Connection
from psycopg2.extensions import cursor as Cursor
from psycopg2.extras import Json, execute_values

from taxi_pipeline import lake
from taxi_pipeline.gold.job import table_prefix
from taxi_pipeline.publish.semantic import semantic_statements
from taxi_pipeline.publish.tables import MARTS, Catalog, MartTable, ddl
from taxi_pipeline.settings import AnalyticsDbSettings
from taxi_pipeline.storage import ObjectStore

LOCK_KEY = 20230101
REPORT_LAYERS = ("silver", "gate", "gold")

log = logging.getLogger(__name__)


class PublishError(RuntimeError):
    pass


def connect(settings: AnalyticsDbSettings) -> Connection:
    return psycopg2.connect(
        host=settings.host,
        port=settings.port,
        dbname=settings.dbname,
        user=settings.user,
        password=settings.password,
        connect_timeout=10,
        application_name="taxi-pipeline-publish",
    )


def _read_parquet(store: ObjectStore, prefix: str) -> list[dict]:
    rows: list[dict] = []
    for key in store.list_keys(prefix):
        if key.endswith(".parquet"):
            rows += pq.read_table(io.BytesIO(store.get_bytes(key))).to_pylist()
    return rows


def read_gold_table(store: ObjectStore, table: MartTable, days: Sequence[date]) -> list[dict]:
    if not table.by_day:
        return _read_parquet(store, f"{table_prefix(table.name)}/")
    rows = []
    for day in days:
        for row in _read_parquet(store, lake.partition_prefix(table_prefix(table.name), day)):
            rows.append({**row, "trip_date": day})
    return rows


def read_reports(store: ObjectStore, run_id: str) -> list[dict]:
    keys = [lake.report_key(layer, run_id) for layer in REPORT_LAYERS]
    return [json.loads(store.get_bytes(key)) for key in keys if store.exists(key)]


def _check_columns(cur: Cursor, catalog: Catalog) -> None:
    for table in MARTS:
        cur.execute(
            "SELECT column_name FROM information_schema.columns"
            " WHERE table_schema = %s AND table_name = %s ORDER BY ordinal_position",
            (catalog.mart, table.name),
        )
        actual = tuple(row[0] for row in cur.fetchall())
        if actual != table.column_names:
            raise PublishError(
                f"{catalog.mart}.{table.name} has columns {actual}, expected "
                f"{table.column_names}; migrate or drop the table before publishing"
            )


def _create_views(cur: Cursor, catalog: Catalog, reader: str | None) -> None:
    if reader is not None:
        cur.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", (reader,))
        if cur.fetchone() is None:
            log.warning("role %s does not exist; bi views are not granted to it", reader)
            reader = None
    for statement, params in semantic_statements(catalog, reader):
        cur.execute(statement, params or None)


def _insert(cur: Cursor, target: str, table: MartTable, rows: list[dict], suffix: str = "") -> None:
    columns = table.column_names
    values = [tuple(row[name] for name in columns) for row in rows]
    sql = f"INSERT INTO {target} ({', '.join(columns)}) VALUES %s{suffix}"
    execute_values(cur, sql, values, page_size=1000)


def _totals(rows: list[dict]) -> tuple[int, int, Decimal]:
    return (
        len(rows),
        sum(row["trips"] for row in rows),
        sum((row["revenue_usd"] for row in rows), Decimal("0")),
    )


def _verify(cur: Cursor, target: str, rows: list[dict], days: list[date]) -> None:
    cur.execute(
        f"SELECT count(*), coalesce(sum(trips), 0), coalesce(sum(revenue_usd), 0)"
        f" FROM {target} WHERE trip_date = ANY(%s)",
        (days,),
    )
    stored = cur.fetchone()
    expected = _totals(rows)
    if tuple(stored) != expected:
        raise PublishError(f"{target}: stored {tuple(stored)} but gold has {expected}")


def publish(
    conn: Connection,
    catalog: Catalog,
    tables: dict[str, list[dict]],
    days: Sequence[date],
    run_id: str,
    reports: Sequence[dict] = (),
    reader: str | None = None,
) -> dict[str, int]:
    days = sorted(days)
    if not days:
        raise PublishError("nothing to publish: empty window")
    counts: dict[str, int] = {}
    with conn, conn.cursor() as cur:
        cur.execute("SELECT pg_advisory_xact_lock(%s)", (LOCK_KEY,))
        for statement in ddl(catalog):
            cur.execute(statement)
        _check_columns(cur, catalog)
        _create_views(cur, catalog, reader)

        for table in MARTS:
            rows = tables[table.name]
            target = f"{catalog.mart}.{table.name}"
            if table.by_day:
                outside = {row["trip_date"] for row in rows} - set(days)
                if outside:
                    raise PublishError(f"{target}: rows outside the window {sorted(outside)}")
                cur.execute(f"DELETE FROM {target} WHERE trip_date = ANY(%s)", (days,))
                _insert(cur, target, table, rows)
                _verify(cur, target, rows, days)
            else:
                key = table.column_names[0]
                updates = ", ".join(f"{name} = EXCLUDED.{name}" for name in table.column_names[1:])
                _insert(cur, target, table, rows, f" ON CONFLICT ({key}) DO UPDATE SET {updates}")
            counts[table.name] = len(rows)

        for report in reports:
            cur.execute(
                f"INSERT INTO {catalog.ops}.quality_reports"
                " (layer, run_id, status, generated_at, report) VALUES (%s, %s, %s, %s, %s)"
                " ON CONFLICT (layer, run_id) DO UPDATE SET status = EXCLUDED.status,"
                " generated_at = EXCLUDED.generated_at, report = EXCLUDED.report,"
                " published_at = now()",
                (
                    report["layer"],
                    report["run_id"],
                    report["status"],
                    report["generated_at"],
                    Json(report),
                ),
            )
        cur.execute(
            f"INSERT INTO {catalog.ops}.publish_runs"
            " (run_id, window_start, window_end, row_counts) VALUES (%s, %s, %s, %s)"
            " ON CONFLICT (run_id) DO UPDATE SET window_start = EXCLUDED.window_start,"
            " window_end = EXCLUDED.window_end, row_counts = EXCLUDED.row_counts,"
            " published_at = now()",
            (run_id, days[0], days[-1] + timedelta(days=1), Json(counts)),
        )
    log.info("published %s to %s and %s: %s", run_id, catalog.mart, catalog.bi, counts)
    return counts


def run_publish(
    store: ObjectStore,
    conn: Connection,
    days: Sequence[date],
    run_id: str,
    catalog: Catalog | None = None,
    reader: str | None = None,
) -> dict[str, int]:
    tables = {table.name: read_gold_table(store, table, days) for table in MARTS}
    reports = read_reports(store, run_id)
    return publish(conn, catalog or Catalog(), tables, days, run_id, reports, reader)
