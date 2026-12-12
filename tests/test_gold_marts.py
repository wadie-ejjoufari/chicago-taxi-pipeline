from datetime import date
from decimal import Decimal

from fakes import trip_row
from spark_frames import DAY, silver_frame
from taxi_pipeline.gold.marts import agg_daily

DAY_2 = date(2023, 1, 3)


def day_trips():
    return [
        trip_row("normal"),
        trip_row(
            "zero",
            trip_seconds="0",
            trip_miles="0",
            fare="10.00",
            tips="0",
            extras="0",
            trip_total="10.00",
        ),
        trip_row(
            "outlier",
            fare="1000.00",
            tips="5.00",
            extras="0",
            trip_total="1005.00",
            pickup_community_area="",
        ),
        {
            **trip_row("no-total", trip_start_timestamp="2023-01-03T08:00:00.000", trip_total=""),
            "_date": DAY_2,
        },
    ]


def by_day(frame):
    return {row["trip_date"]: row.asDict() for row in frame.collect()}


def test_agg_daily_has_one_row_per_day(spark):
    daily = agg_daily(silver_frame(spark, day_trips()))

    assert sorted(by_day(daily)) == [DAY, DAY_2]
    assert daily.columns[0] == "trip_date"


def test_agg_daily_sums_money_exactly(spark):
    row = by_day(agg_daily(silver_frame(spark, day_trips())))[DAY]

    assert row["trips"] == 3
    assert row["revenue_usd"] == Decimal("1040.00")
    assert row["revenue_excl_outliers_usd"] == Decimal("35.00")
    assert (row["fare_usd"], row["tips_usd"], row["tolls_usd"], row["extras_usd"]) == (
        Decimal("1030.00"),
        Decimal("9.00"),
        Decimal("0.00"),
        Decimal("1.00"),
    )
    assert row["avg_revenue_per_trip_usd"] == Decimal("346.67")
    assert row["amount_outlier_trips"] == 1


def test_agg_daily_averages_only_valid_durations_and_distances(spark):
    row = by_day(agg_daily(silver_frame(spark, day_trips())))[DAY]

    assert (row["duration_trips"], row["avg_trip_minutes"]) == (2, 30.0)
    assert (row["distance_trips"], row["avg_trip_miles"]) == (2, 10.0)
    assert row["unknown_pickup_trips"] == 1


def test_agg_daily_counts_trips_without_a_total(spark):
    row = by_day(agg_daily(silver_frame(spark, day_trips())))[DAY_2]

    assert (row["trips"], row["trips_missing_total"]) == (1, 1)
    assert row["revenue_usd"] == Decimal("0.00")
    assert row["avg_revenue_per_trip_usd"] is None
    assert row["fare_usd"] == Decimal("20.00")


def test_agg_daily_types(spark):
    schema = agg_daily(silver_frame(spark, day_trips())).schema

    assert schema["revenue_usd"].dataType.simpleString() == "decimal(18,2)"
    assert schema["avg_revenue_per_trip_usd"].dataType.simpleString() == "decimal(10,2)"
    assert schema["trips"].dataType.simpleString() == "bigint"
    assert schema["avg_trip_minutes"].dataType.simpleString() == "double"
