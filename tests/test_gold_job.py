import json
from datetime import date
from decimal import Decimal

import pytest

from fakes import seed_bronze, trips_on
from taxi_pipeline.gold import job as gold_job
from taxi_pipeline.gold.job import (
    DIM_ZONE,
    GoldReconciliationError,
    report_key,
    run_gold,
    table_prefix,
)
from taxi_pipeline.silver.job import run_silver

DAY_1, DAY_2, DAY_3 = date(2023, 1, 2), date(2023, 1, 3), date(2023, 1, 4)


@pytest.fixture
def silver_lake(spark, lake):
    store, root = lake
    seed_bronze(store, DAY_1, [trips_on(DAY_1, 3) + trips_on(DAY_1, 1, prefix="x", fare="bad")])
    seed_bronze(store, DAY_2, [trips_on(DAY_2, 2, pickup_community_area="32")])
    seed_bronze(store, DAY_3, [trips_on(DAY_3, 2, fare="bad")])
    run_silver(spark, store, root, [DAY_1, DAY_2, DAY_3], "silver")
    return store, root


def read(spark, root, name):
    return spark.read.parquet(f"{root}/{table_prefix(name)}")


def parquet_files(store, name, day):
    prefix = f"{table_prefix(name)}/trip_date={day.isoformat()}/"
    return [key for key in store.list_keys(prefix) if key.endswith(".parquet")]


def test_run_gold_writes_reconciled_marts(spark, silver_lake):
    store, root = silver_lake

    report = run_gold(spark, store, root, [DAY_1, DAY_2, DAY_3], "gold-1")

    assert report["status"] == "ok"
    assert report["silver"] == {
        "trips": 5,
        "revenue_usd": "125.00",
        "days_with_trips": 2,
        "days_without_trips": ["2023-01-04"],
    }
    assert [(check["table"], check["passed"]) for check in report["tables"]] == [
        ("agg_daily", True),
        ("agg_zone_daily", True),
        ("agg_hourly", True),
        ("agg_payment_daily", True),
    ]
    assert json.loads(store.get_bytes(report_key("gold-1"))) == report

    daily = {row["trip_date"]: row for row in read(spark, root, "agg_daily").collect()}
    assert (daily[DAY_1]["trips"], daily[DAY_1]["revenue_usd"]) == (3, Decimal("75.00"))
    assert (daily[DAY_2]["trips"], daily[DAY_2]["revenue_usd"]) == (2, Decimal("50.00"))
    zones = read(spark, root, "agg_zone_daily").where(f"trip_date = '{DAY_2}'").collect()
    assert [(row["pickup_zone"], row["pickup_rank"]) for row in zones] == [("Loop", 1)]
    assert read(spark, root, DIM_ZONE).count() == 77


def test_rerun_replaces_only_the_window_partitions(spark, silver_lake):
    store, root = silver_lake
    run_gold(spark, store, root, [DAY_1, DAY_2], "gold-1")
    day_1_files = parquet_files(store, "agg_daily", DAY_1)
    day_2_files = parquet_files(store, "agg_daily", DAY_2)

    run_gold(spark, store, root, [DAY_2], "gold-2")
    run_gold(spark, store, root, [DAY_2], "gold-3")

    assert parquet_files(store, "agg_daily", DAY_1) == day_1_files
    assert parquet_files(store, "agg_daily", DAY_2) != day_2_files
    assert len(parquet_files(store, "agg_daily", DAY_2)) == 1
    assert read(spark, root, "agg_daily").count() == 2
    assert read(spark, root, DIM_ZONE).count() == 77


@pytest.mark.parametrize(
    ("tamper", "expected"),
    [
        (lambda frame: frame.where(f"trip_date != '{DAY_2}'"), {"mismatched_days": ["2023-01-03"]}),
        (lambda frame: frame.unionByName(frame), {"duplicate_keys": 2}),
    ],
)
def test_gold_that_does_not_match_silver_fails_after_the_report(
    spark, silver_lake, monkeypatch, tamper, expected
):
    store, root = silver_lake
    build = gold_job.build_marts

    def tampered(silver, zones):
        marts = build(silver, zones)
        return {**marts, "agg_hourly": tamper(marts["agg_hourly"])}

    monkeypatch.setattr(gold_job, "build_marts", tampered)

    with pytest.raises(GoldReconciliationError, match="agg_hourly"):
        run_gold(spark, store, root, [DAY_1, DAY_2], "tampered")

    report = json.loads(store.get_bytes(report_key("tampered")))
    hourly = next(check for check in report["tables"] if check["table"] == "agg_hourly")
    assert report["status"] == "failed"
    assert hourly["passed"] is False
    assert {key: hourly[key] for key in expected} == expected
    assert all(check["passed"] for check in report["tables"] if check["table"] != "agg_hourly")
