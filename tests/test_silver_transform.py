from datetime import date, datetime
from decimal import Decimal

import pytest
from pyspark.sql.types import DateType, StringType, StructField, StructType

from fakes import trip_row
from taxi_pipeline.ingest.soda import SODA_COLUMNS
from taxi_pipeline.silver.schema import RAW_SCHEMA, TYPED_COLUMNS
from taxi_pipeline.silver.transform import FLAG_COLUMNS, LINEAGE_COLUMNS, to_silver

DAY = date(2023, 1, 2)
INPUT_SCHEMA = StructType(
    RAW_SCHEMA.fields
    + [
        StructField("trip_date", DateType()),
        StructField("bronze_attempt_id", StringType()),
        StructField("source_file", StringType()),
    ]
)


def run(spark, rows, *, attempt="a1", source="page-00000.csv"):
    records = []
    for row in rows:
        lineage = (row.pop("_date", DAY), row.pop("_attempt", attempt), row.pop("_source", source))
        records.append(tuple(row[name] for name in SODA_COLUMNS) + lineage)
    frames = to_silver(spark.createDataFrame(records, INPUT_SCHEMA))
    clean = [row.asDict() for row in frames.clean.collect()]
    rejected = [row.asDict() for row in frames.rejected.collect()]
    return clean, rejected


def only_clean(spark, **overrides):
    clean, rejected = run(spark, [trip_row(**overrides)])
    assert rejected == []
    return clean[0]


def test_valid_trip_is_typed(spark):
    row = only_clean(spark)

    assert row["trip_start_timestamp"] == datetime(2023, 1, 2, 10, 0)
    assert row["trip_end_timestamp"] == datetime(2023, 1, 2, 10, 30)
    assert row["trip_seconds"] == 1800
    assert row["trip_miles"] == 10.0
    assert row["pickup_community_area"] == 8
    assert row["fare"] == Decimal("20.00")
    assert row["trip_total"] == Decimal("25.00")
    assert row["company"] == "Flash Cab"


def test_clean_columns_are_typed_flags_and_lineage(spark):
    frames = to_silver(spark.createDataFrame([], INPUT_SCHEMA))

    assert frames.clean.columns == [
        *TYPED_COLUMNS,
        *FLAG_COLUMNS[:5],
        "amount_gap",
        *FLAG_COLUMNS[5:],
        *LINEAGE_COLUMNS,
    ]
    assert frames.rejected.columns == ["trip_id", "reject_reasons", "raw", *LINEAGE_COLUMNS]


def test_blank_optional_values_become_null_and_values_are_trimmed(spark):
    row = only_clean(spark, dropoff_community_area="", company="  ", trip_seconds=" 1800 ")

    assert row["dropoff_community_area"] is None
    assert row["company"] is None
    assert row["trip_seconds"] == 1800


@pytest.mark.parametrize(
    ("overrides", "reasons"),
    [
        ({"trip_id": ""}, ["missing_trip_id"]),
        ({"trip_start_timestamp": ""}, ["missing_trip_start_timestamp"]),
        ({"trip_start_timestamp": "2023-02-30T10:00:00.000"}, ["invalid_trip_start_timestamp"]),
        ({"trip_end_timestamp": "yesterday"}, ["invalid_trip_end_timestamp"]),
        ({"trip_seconds": "7.6"}, ["invalid_trip_seconds"]),
        ({"trip_miles": "ten"}, ["invalid_trip_miles"]),
        ({"pickup_community_area": "8.0"}, ["invalid_pickup_community_area"]),
        ({"fare": "47.004"}, ["invalid_fare"]),
        ({"tips": "$4"}, ["invalid_tips"]),
        ({"pickup_centroid_latitude": "north"}, ["invalid_pickup_centroid_latitude"]),
        ({"trip_start_timestamp": "2023-01-03T00:00:00.000"}, ["start_outside_trip_date"]),
        ({"trip_start_timestamp": "2023-01-01T23:59:59.999"}, ["start_outside_trip_date"]),
        ({"tips": "-1.00"}, ["negative_tips"]),
        ({"trip_total": "-25.00"}, ["negative_trip_total"]),
        (
            {"trip_id": "", "fare": "abc", "tips": "-1"},
            ["missing_trip_id", "invalid_fare", "negative_tips"],
        ),
    ],
)
def test_reject_reasons(spark, overrides, reasons):
    clean, rejected = run(spark, [trip_row(**overrides)])

    assert clean == []
    assert rejected[0]["reject_reasons"] == reasons


def test_rejected_rows_keep_raw_values_and_lineage(spark):
    _, rejected = run(spark, [trip_row("bad", fare="abc")], attempt="a9", source="p.csv")

    assert rejected[0]["raw"]["fare"] == "abc"
    assert rejected[0]["raw"]["pickup_centroid_location"] == ""
    assert (rejected[0]["trip_date"], rejected[0]["bronze_attempt_id"]) == (DAY, "a9")
    assert rejected[0]["source_file"] == "p.csv"


@pytest.mark.parametrize("start", ["2023-01-02T00:00:00.000", "2023-01-02T23:59:59.999"])
def test_trips_on_the_day_boundaries_are_kept(spark, start):
    assert only_clean(spark, trip_start_timestamp=start, trip_end_timestamp="")["trip_id"]


BASE_FLAGS = {
    "is_duration_valid": True,
    "is_distance_valid": True,
    "is_end_valid": True,
    "is_speed_plausible": True,
    "is_amount_outlier": False,
    "is_amount_consistent": True,
    "is_pickup_area_known": True,
}


@pytest.mark.parametrize(
    ("overrides", "changed"),
    [
        ({}, {}),
        ({"trip_seconds": "0"}, {"is_duration_valid": False, "is_speed_plausible": None}),
        ({"trip_seconds": "21600"}, {}),
        ({"trip_seconds": "21601"}, {"is_duration_valid": False, "is_speed_plausible": None}),
        ({"trip_seconds": ""}, {"is_duration_valid": False, "is_speed_plausible": None}),
        ({"trip_miles": "0"}, {"is_distance_valid": False, "is_speed_plausible": None}),
        ({"trip_miles": "100.1"}, {"is_distance_valid": False, "is_speed_plausible": None}),
        ({"trip_seconds": "60", "trip_miles": "10"}, {"is_speed_plausible": False}),
        ({"trip_end_timestamp": "2023-01-02T09:59:59.000"}, {"is_end_valid": False}),
        ({"trip_end_timestamp": ""}, {"is_end_valid": False}),
        ({"fare": "1000.00", "trip_total": "1005.00"}, {"is_amount_outlier": True}),
        ({"trip_total": "25.50"}, {"is_amount_consistent": False}),
        ({"trip_total": ""}, {"is_amount_consistent": False}),
        ({"pickup_community_area": "77"}, {}),
        ({"pickup_community_area": "0"}, {"is_pickup_area_known": False}),
        ({"pickup_community_area": "78"}, {"is_pickup_area_known": False}),
        ({"pickup_community_area": ""}, {"is_pickup_area_known": False}),
    ],
)
def test_quality_flags(spark, overrides, changed):
    row = only_clean(spark, **overrides)

    assert {name: row[name] for name in FLAG_COLUMNS} == {**BASE_FLAGS, **changed}


@pytest.mark.parametrize(
    ("overrides", "gap"),
    [
        ({}, Decimal("0.00")),
        ({"trip_total": "25.50"}, Decimal("0.50")),
        ({"tips": "", "tolls": "", "trip_total": "21.00"}, Decimal("0.00")),
        ({"trip_total": ""}, None),
    ],
)
def test_amount_gap(spark, overrides, gap):
    assert only_clean(spark, **overrides)["amount_gap"] == gap


def test_earliest_attempt_wins_duplicates(spark):
    late = {**trip_row("t", fare="21.00", trip_total="26.00"), "_attempt": "b"}
    early = {**trip_row("t"), "_attempt": "a"}

    clean, rejected = run(spark, [late, early])

    assert [(row["trip_id"], row["bronze_attempt_id"]) for row in clean] == [("t", "a")]
    assert [(row["bronze_attempt_id"], row["reject_reasons"]) for row in rejected] == [
        ("b", ["duplicate_trip_id"])
    ]


def test_first_file_wins_duplicates_within_an_attempt(spark):
    rows = [
        {**trip_row("t"), "_source": "page-00001.csv"},
        {**trip_row("t"), "_source": "page-00000.csv"},
    ]

    clean, rejected = run(spark, rows)

    assert [row["source_file"] for row in clean] == ["page-00000.csv"]
    assert [row["source_file"] for row in rejected] == ["page-00001.csv"]


def test_duplicate_tie_break_does_not_depend_on_input_order(spark):
    first, second = trip_row("t", fare="20.00"), trip_row("t", fare="21.00", trip_total="26.00")

    forward, _ = run(spark, [dict(first), dict(second)])
    backward, _ = run(spark, [dict(second), dict(first)])

    assert forward[0]["fare"] == backward[0]["fare"]


def test_exact_duplicate_rows_keep_one(spark):
    clean, rejected = run(spark, [trip_row("t"), trip_row("t")])

    assert len(clean) == 1
    assert [row["reject_reasons"] for row in rejected] == [["duplicate_trip_id"]]


def test_invalid_rows_do_not_compete_in_deduplication(spark):
    clean, rejected = run(spark, [{**trip_row("t", fare="abc"), "_attempt": "a"}, trip_row("t")])

    assert [row["bronze_attempt_id"] for row in clean] == ["a1"]
    assert [row["reject_reasons"] for row in rejected] == [["invalid_fare"]]


def test_every_input_row_is_either_clean_or_rejected(spark):
    rows = [trip_row(f"t{i % 7}", fare="abc" if i % 5 == 0 else "20.00") for i in range(40)]

    clean, rejected = run(spark, rows)

    assert len(clean) + len(rejected) == 40
    assert len({row["trip_id"] for row in clean}) == len(clean)
