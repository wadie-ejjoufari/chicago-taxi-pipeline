import json
from datetime import date

import pytest

from fakes import LocalStore, rows_csv, trip_row
from taxi_pipeline.ingest.bronze import day_prefix, manifest_key
from taxi_pipeline.silver.job import (
    REJECTED_PREFIX,
    SILVER_PREFIX,
    MissingBronzeError,
    SilverReconciliationError,
    clean_schema,
    load_bronze,
    report_key,
    run_silver,
)

DAY_1, DAY_2 = date(2023, 1, 2), date(2023, 1, 3)
ATTEMPT = "20261212T100000Z-abc123"


@pytest.fixture
def lake(tmp_path):
    return LocalStore(tmp_path), tmp_path.as_uri()


def trips_on(day, count, prefix="t", **overrides):
    start = f"{day.isoformat()}T10:00:00.000"
    return [
        trip_row(f"{prefix}{day:%m%d}-{i}", trip_start_timestamp=start, **overrides)
        for i in range(count)
    ]


def seed_bronze(store, day, pages, *, attempt=ATTEMPT, manifest_rows=None):
    entries = []
    for index, rows in enumerate(pages):
        key = f"{day_prefix(day)}/attempt={attempt}/page-{index:05d}.csv"
        store.put_bytes(key, rows_csv(rows).encode())
        entries.append({"key": key, "rows": len(rows)})
    rows = sum(entry["rows"] for entry in entries)
    manifest = {
        "trip_date": day.isoformat(),
        "attempt_id": attempt,
        "rows": rows if manifest_rows is None else manifest_rows,
        "pages": entries,
    }
    store.put_bytes(manifest_key(day), json.dumps(manifest).encode())


def parquet_files(store, table_prefix, day):
    return [
        key
        for key in store.list_keys(f"{table_prefix}/trip_date={day.isoformat()}/")
        if key.endswith(".parquet")
    ]


def test_run_silver_writes_both_tables_and_a_balanced_report(spark, lake):
    store, root = lake
    seed_bronze(store, DAY_1, [trips_on(DAY_1, 3), trips_on(DAY_1, 1, prefix="bad", fare="x")])
    seed_bronze(store, DAY_2, [trips_on(DAY_2, 2) + trips_on(DAY_2, 1)])

    report = run_silver(spark, store, root, [DAY_1, DAY_2], "manual__1")

    assert report["status"] == "ok"
    assert report["totals"] == {"bronze": 7, "clean": 5, "rejected": 2}
    assert report["days"] == [
        {"trip_date": "2023-01-02", "bronze": 4, "clean": 3, "rejected": 1, "balanced": True},
        {"trip_date": "2023-01-03", "bronze": 3, "clean": 2, "rejected": 1, "balanced": True},
    ]
    assert report["reject_reasons"] == {"duplicate_trip_id": 1, "invalid_fare": 1}
    assert report["flags"]["is_duration_valid"] == {"true": 5, "false": 0}
    assert json.loads(store.get_bytes(report_key("manual__1"))) == report
    assert spark.read.parquet(f"{root}/{SILVER_PREFIX}").count() == 5
    for day in (DAY_1, DAY_2):
        assert len(parquet_files(store, SILVER_PREFIX, day)) == 1


def test_lineage_comes_from_the_bronze_path(spark, lake):
    store, root = lake
    seed_bronze(store, DAY_1, [trips_on(DAY_1, 1)])

    raw, expected = load_bronze(spark, store, root, [DAY_1])
    row = raw.first()

    assert expected == {"2023-01-02": 1}
    assert (row["trip_date"], row["bronze_attempt_id"]) == (DAY_1, ATTEMPT)
    assert row["source_file"].endswith(f"attempt={ATTEMPT}/page-00000.csv")


def test_only_files_listed_in_the_manifest_are_read(spark, lake):
    store, root = lake
    seed_bronze(store, DAY_1, [trips_on(DAY_1, 5, prefix="old")], attempt="old-attempt")
    seed_bronze(store, DAY_1, [trips_on(DAY_1, 2)])

    raw, _ = load_bronze(spark, store, root, [DAY_1])

    assert {row["bronze_attempt_id"] for row in raw.collect()} == {ATTEMPT}
    assert raw.count() == 2


def test_quoted_fields_with_newlines_and_quotes_are_one_row(spark, lake):
    store, root = lake
    seed_bronze(store, DAY_1, [trips_on(DAY_1, 1, company='Taxi "A",\nInc')])

    raw, _ = load_bronze(spark, store, root, [DAY_1])

    assert [row["company"] for row in raw.collect()] == ['Taxi "A",\nInc']


def test_unexpected_header_fails_the_read(spark, lake):
    store, root = lake
    seed_bronze(store, DAY_1, [trips_on(DAY_1, 1)])
    key = f"{day_prefix(DAY_1)}/attempt={ATTEMPT}/page-00000.csv"
    store.put_bytes(key, store.get_bytes(key).replace(b'"fare"', b'"fare_usd"', 1))

    raw, _ = load_bronze(spark, store, root, [DAY_1])

    with pytest.raises(Exception, match="CSV header does not conform to the schema"):
        raw.collect()


def test_rerun_replaces_only_the_window_partitions(spark, lake):
    store, root = lake
    seed_bronze(store, DAY_1, [trips_on(DAY_1, 3)])
    seed_bronze(store, DAY_2, [trips_on(DAY_2, 2)])
    run_silver(spark, store, root, [DAY_1, DAY_2], "first")
    day_2_files = parquet_files(store, SILVER_PREFIX, DAY_2)

    seed_bronze(store, DAY_1, [trips_on(DAY_1, 4)], attempt="20261213T000000Z-def456")
    report = run_silver(spark, store, root, [DAY_1], "second")

    silver = spark.read.parquet(f"{root}/{SILVER_PREFIX}")
    assert report["totals"] == {"bronze": 4, "clean": 4, "rejected": 0}
    assert silver.where(f"trip_date = '{DAY_1}'").count() == 4
    assert {
        row["bronze_attempt_id"] for row in silver.where(f"trip_date = '{DAY_1}'").collect()
    } == {"20261213T000000Z-def456"}
    assert parquet_files(store, SILVER_PREFIX, DAY_2) == day_2_files
    assert silver.count() == 6


def test_missing_manifest_fails_before_touching_silver(spark, lake):
    store, root = lake
    seed_bronze(store, DAY_1, [trips_on(DAY_1, 2)])
    run_silver(spark, store, root, [DAY_1], "first")
    before = parquet_files(store, SILVER_PREFIX, DAY_1)

    with pytest.raises(MissingBronzeError, match="2023-01-03"):
        run_silver(spark, store, root, [DAY_1, DAY_2], "second")

    assert parquet_files(store, SILVER_PREFIX, DAY_1) == before
    assert not store.exists(report_key("second"))


def test_unbalanced_day_fails_after_writing_the_report(spark, lake):
    store, root = lake
    seed_bronze(store, DAY_1, [trips_on(DAY_1, 2)], manifest_rows=3)
    seed_bronze(store, DAY_2, [trips_on(DAY_2, 2)])

    with pytest.raises(SilverReconciliationError, match="1 day"):
        run_silver(spark, store, root, [DAY_1, DAY_2], "unbalanced")

    report = json.loads(store.get_bytes(report_key("unbalanced")))
    assert report["status"] == "unbalanced"
    assert [day["balanced"] for day in report["days"]] == [False, True]


def test_window_without_rejects_still_reports(spark, lake):
    store, root = lake
    seed_bronze(store, DAY_1, [trips_on(DAY_1, 2)])

    report = run_silver(spark, store, root, [DAY_1], "clean-only")

    assert report["reject_reasons"] == {}
    assert parquet_files(store, REJECTED_PREFIX, DAY_1) == []


def test_report_key_is_path_safe():
    assert report_key("manual__2026-12-12T10:00:00+00:00") == (
        "ops/quality/silver/run_id=manual__2026-12-12T10_00_00_00_00/report.json"
    )


def test_clean_schema_matches_the_written_table(spark, lake):
    store, root = lake
    seed_bronze(store, DAY_1, [trips_on(DAY_1, 1)])
    run_silver(spark, store, root, [DAY_1], "schema")

    written = spark.read.parquet(f"{root}/{SILVER_PREFIX}").schema

    assert {f.name: f.dataType for f in clean_schema(spark)} == {
        f.name: f.dataType for f in written
    }
