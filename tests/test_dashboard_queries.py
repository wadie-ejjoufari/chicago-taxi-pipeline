from datetime import date
from decimal import Decimal

import pytest

import queries
from fakes import PUBLISHED_DAYS
from taxi_pipeline.publish.postgres import run_publish

DAY_1, DAY_2 = PUBLISHED_DAYS
END = date(2023, 1, 4)


@pytest.fixture
def bi(gold_lake, pg):
    conn, catalog = pg
    run_publish(gold_lake, conn, list(PUBLISHED_DAYS), "run-1", catalog)
    return conn, catalog.bi


def test_coverage_and_kpis(bi):
    conn, schema = bi

    assert queries.coverage(conn, schema)["days"] == 2
    kpis = queries.kpis(conn, DAY_1, END, schema)
    assert (kpis["days"], kpis["trips"], kpis["revenue_usd"]) == (2, 5, Decimal("125.00"))
    assert kpis["avg_revenue_per_trip_usd"] == Decimal("25")
    assert kpis["avg_trip_minutes"] == Decimal("30")
    assert kpis["tip_to_fare_ratio"] == Decimal("0.2")


def test_kpis_of_an_empty_window_are_zero_or_null(bi):
    conn, schema = bi

    kpis = queries.kpis(conn, date(2024, 1, 1), date(2024, 1, 2), schema)

    assert (kpis["days"], kpis["trips"], kpis["avg_trip_minutes"]) == (0, 0, None)


def test_window_is_end_exclusive(bi):
    conn, schema = bi

    assert [row["trip_date"] for row in queries.daily(conn, DAY_1, DAY_2, schema)] == [DAY_1]


def test_zone_payment_and_hourly_breakdowns(bi):
    conn, schema = bi

    zones = queries.top_zones(conn, DAY_1, END, 10, schema)
    assert [(z["pickup_rank"], z["pickup_zone"], z["trips"]) for z in zones] == [
        (1, "Near North Side", 3),
        (2, "Loop", 2),
    ]
    payments = queries.payment_mix(conn, DAY_1, END, schema)
    assert [(p["payment_type"], p["trips"], p["trip_share"]) for p in payments] == [
        ("Credit Card", 3, Decimal("0.6")),
        ("Unknown", 2, Decimal("0.4")),
    ]
    hourly = queries.hourly_profile(conn, DAY_1, END, schema)
    assert [(h["day_type"], h["pickup_hour"], h["avg_trips_per_day"]) for h in hourly] == [
        ("Weekday", 10, Decimal("2.5"))
    ]


def test_quality_and_runs(bi):
    conn, schema = bi

    quality = queries.latest_silver_quality(conn, schema)
    assert (quality["status"], quality["rejected_rows"]) == ("ok", 1)
    assert [run["run_id"] for run in queries.pipeline_runs(conn, 10, schema)] == ["run-1"]


def test_schema_name_is_validated(bi):
    conn, _ = bi

    with pytest.raises(ValueError, match="invalid schema"):
        queries.coverage(conn, "bi; select 1")
