import uuid
from datetime import date
from decimal import Decimal

import psycopg2
import pytest

from fakes import seed_bronze, trips_on
from taxi_pipeline.gold.job import run_gold
from taxi_pipeline.publish.postgres import (
    PublishError,
    connect,
    publish,
    read_gold_table,
    run_publish,
)
from taxi_pipeline.publish.tables import MARTS, MARTS_BY_NAME, Catalog
from taxi_pipeline.settings import Settings
from taxi_pipeline.silver.job import run_silver

DAY_1, DAY_2 = date(2023, 1, 2), date(2023, 1, 3)
DAYS = [DAY_1, DAY_2]


@pytest.fixture
def pg():
    try:
        conn = connect(Settings.from_env().analytics_db)
    except psycopg2.OperationalError as exc:
        pytest.skip(f"analytics postgres not reachable: {str(exc).strip()[:80]}")
    suffix = uuid.uuid4().hex[:8]
    catalog = Catalog(mart=f"t{suffix}_mart", ops=f"t{suffix}_ops")
    yield conn, catalog
    conn.rollback()
    with conn, conn.cursor() as cur:
        cur.execute(f"DROP SCHEMA IF EXISTS {catalog.mart} CASCADE")
        cur.execute(f"DROP SCHEMA IF EXISTS {catalog.ops} CASCADE")
    conn.close()


@pytest.fixture(scope="module")
def gold_lake(spark, tmp_path_factory):
    from fakes import LocalStore

    root = tmp_path_factory.mktemp("lake")
    store = LocalStore(root)
    seed_bronze(store, DAY_1, [trips_on(DAY_1, 3) + trips_on(DAY_1, 1, prefix="x", fare="bad")])
    seed_bronze(store, DAY_2, [trips_on(DAY_2, 2, pickup_community_area="32", payment_type="")])
    run_silver(spark, store, root.as_uri(), DAYS, "run-1")
    run_gold(spark, store, root.as_uri(), DAYS, "run-1")
    return store


def query(conn, sql):
    with conn.cursor() as cur:
        cur.execute(sql)
        return cur.fetchall()


def test_reads_gold_partitions_with_their_trip_date(gold_lake):
    daily = read_gold_table(gold_lake, MARTS_BY_NAME["agg_daily"], DAYS)
    zones = read_gold_table(gold_lake, MARTS_BY_NAME["dim_zone"], DAYS)

    assert sorted((row["trip_date"], row["trips"]) for row in daily) == [(DAY_1, 3), (DAY_2, 2)]
    assert sorted(row["revenue_usd"] for row in daily) == [Decimal("50.00"), Decimal("75.00")]
    assert len(zones) == 77


def test_publish_loads_every_mart_and_the_run_records(gold_lake, pg):
    conn, catalog = pg

    counts = run_publish(gold_lake, conn, DAYS, "run-1", catalog)

    assert counts == {
        "dim_zone": 77,
        "agg_daily": 2,
        "agg_zone_daily": 2,
        "agg_hourly": 2,
        "agg_payment_daily": 2,
    }
    for table in MARTS:
        assert query(conn, f"SELECT count(*) FROM {catalog.mart}.{table.name}") == [
            (counts[table.name],)
        ]
    assert query(
        conn, f"SELECT trip_date, trips, revenue_usd FROM {catalog.mart}.agg_daily ORDER BY 1"
    ) == [(DAY_1, 3, Decimal("75.00")), (DAY_2, 2, Decimal("50.00"))]
    assert query(
        conn,
        f"SELECT z.pickup_zone, d.name FROM {catalog.mart}.agg_zone_daily z"
        f" JOIN {catalog.mart}.dim_zone d ON d.community_area = z.pickup_community_area"
        f" WHERE z.trip_date = '{DAY_2}'",
    ) == [("Loop", "Loop")]
    assert query(conn, f"SELECT layer, status FROM {catalog.ops}.quality_reports ORDER BY 1") == [
        ("gold", "ok"),
        ("silver", "ok"),
    ]
    assert query(conn, f"SELECT window_start, window_end FROM {catalog.ops}.publish_runs") == [
        (DAY_1, date(2023, 1, 4))
    ]


def test_republishing_replaces_only_the_window_days(gold_lake, pg):
    conn, catalog = pg
    run_publish(gold_lake, conn, DAYS, "run-1", catalog)
    with conn, conn.cursor() as cur:
        cur.execute(f"UPDATE {catalog.mart}.agg_daily SET trips = 999")

    run_publish(gold_lake, conn, [DAY_2], "run-2", catalog)
    run_publish(gold_lake, conn, [DAY_2], "run-2", catalog)

    assert query(conn, f"SELECT trip_date, trips FROM {catalog.mart}.agg_daily ORDER BY 1") == [
        (DAY_1, 999),
        (DAY_2, 2),
    ]
    assert query(conn, f"SELECT count(*) FROM {catalog.mart}.dim_zone") == [(77,)]
    assert query(conn, f"SELECT run_id FROM {catalog.ops}.publish_runs ORDER BY 1") == [
        ("run-1",),
        ("run-2",),
    ]


def tables_from(gold_lake):
    return {table.name: read_gold_table(gold_lake, table, DAYS) for table in MARTS}


def test_a_failure_rolls_back_the_whole_publish(gold_lake, pg):
    conn, catalog = pg
    run_publish(gold_lake, conn, DAYS, "run-1", catalog)
    tables = tables_from(gold_lake)
    tables["agg_daily"] = [{**row, "trips": 0} for row in tables["agg_daily"]]
    tables["agg_hourly"] = [{**row, "pickup_hour": 99} for row in tables["agg_hourly"]]

    with pytest.raises(psycopg2.errors.CheckViolation):
        publish(conn, catalog, tables, DAYS, "broken")

    assert query(conn, f"SELECT sum(trips) FROM {catalog.mart}.agg_daily") == [(5,)]
    assert query(conn, f"SELECT count(*) FROM {catalog.mart}.agg_hourly") == [(2,)]
    assert query(conn, f"SELECT run_id FROM {catalog.ops}.publish_runs") == [("run-1",)]


def test_rows_outside_the_window_are_refused(gold_lake, pg):
    conn, catalog = pg
    tables = tables_from(gold_lake)

    with pytest.raises(PublishError, match="outside the window"):
        publish(conn, catalog, tables, [DAY_1], "partial")


def test_schema_drift_is_refused(gold_lake, pg):
    conn, catalog = pg
    run_publish(gold_lake, conn, DAYS, "run-1", catalog)
    with conn, conn.cursor() as cur:
        cur.execute(f"ALTER TABLE {catalog.mart}.agg_hourly ADD COLUMN extra integer")

    with pytest.raises(PublishError, match="agg_hourly has columns"):
        run_publish(gold_lake, conn, DAYS, "run-2", catalog)


def test_empty_window_is_refused(gold_lake, pg):
    conn, catalog = pg

    with pytest.raises(PublishError, match="empty window"):
        publish(conn, catalog, tables_from(gold_lake), [], "empty")
