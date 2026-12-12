from datetime import date
from decimal import Decimal

from fakes import trip_row
from spark_frames import DAY, silver_frame
from taxi_pipeline.gold.marts import agg_daily, agg_hourly, agg_payment_daily, agg_zone_daily
from taxi_pipeline.gold.zones import zone_frame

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


def zone_rows(spark, areas):
    rows = [trip_row(f"t{i}", pickup_community_area=area) for i, area in enumerate(areas)]
    zones = agg_zone_daily(silver_frame(spark, rows), zone_frame(spark))
    return {row["pickup_zone"]: row.asDict() for row in zones.collect()}


def test_zone_mart_ranks_known_zones_by_trips(spark):
    zones = zone_rows(spark, ["8", "8", "8", "32", "32", "6", "0", ""])

    assert {name: row["pickup_rank"] for name, row in zones.items()} == {
        "Near North Side": 1,
        "Loop": 2,
        "Lake View": 3,
        "Unknown": None,
    }
    assert zones["Near North Side"]["pickup_community_area"] == 8
    assert zones["Unknown"]["pickup_community_area"] is None
    assert zones["Unknown"]["trips"] == 2


def test_zone_mart_rows_add_up_to_the_day(spark):
    zones = zone_rows(spark, ["8", "8", "32", "0", "99"])

    assert sum(row["trips"] for row in zones.values()) == 5
    assert sum(row["revenue_usd"] for row in zones.values()) == Decimal("125.00")
    assert sum(row["trip_share"] for row in zones.values()) == 1.0
    assert zones["Near North Side"]["trip_share"] == 0.4


def test_zone_mart_ties_share_a_rank(spark):
    zones = zone_rows(spark, ["8", "32", "6", "6"])

    assert [zones[name]["pickup_rank"] for name in ("Lake View", "Near North Side", "Loop")] == [
        1,
        2,
        2,
    ]


def test_zone_mart_keeps_the_shared_metrics(spark):
    rows = [trip_row("t", pickup_community_area="8")]
    zones = agg_zone_daily(silver_frame(spark, rows), zone_frame(spark))
    daily = agg_daily(silver_frame(spark, rows))

    assert zones.columns[:5] == [
        "trip_date",
        "pickup_community_area",
        "pickup_zone",
        "pickup_rank",
        "trip_share",
    ]
    assert zones.columns[5:] == daily.columns[1:]


def test_hourly_mart_buckets_by_pickup_hour(spark):
    rows = [
        trip_row("a", trip_start_timestamp="2023-01-02T00:00:00.000"),
        trip_row("b", trip_start_timestamp="2023-01-02T10:59:59.999"),
        trip_row("c", trip_start_timestamp="2023-01-02T10:00:00.000"),
        trip_row("d", trip_start_timestamp="2023-01-02T23:30:00.000"),
    ]

    hourly = agg_hourly(silver_frame(spark, rows))

    assert {row["pickup_hour"]: row["trips"] for row in hourly.collect()} == {0: 1, 10: 2, 23: 1}
    assert hourly.columns[:2] == ["trip_date", "pickup_hour"]


def test_payment_mart_groups_missing_payment_types(spark):
    rows = [
        trip_row("a", payment_type="Cash"),
        trip_row("b", payment_type="Credit Card", tips="6.00", trip_total="27.00"),
        trip_row("c", payment_type="Credit Card"),
        trip_row("d", payment_type=""),
    ]

    payments = {
        row["payment_type"]: row.asDict()
        for row in agg_payment_daily(silver_frame(spark, rows)).collect()
    }

    assert {name: row["trips"] for name, row in payments.items()} == {
        "Cash": 1,
        "Credit Card": 2,
        "Unknown": 1,
    }
    assert payments["Credit Card"]["tips_usd"] == Decimal("10.00")
