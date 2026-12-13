import json

import pytest

from fakes import InMemoryStore
from taxi_pipeline import lake
from taxi_pipeline.quality_gate import (
    FLAG_CHECKS,
    MissingSilverReportError,
    QualityGateError,
    evaluate,
    report_key,
    run_gate,
)
from taxi_pipeline.settings import QualitySettings

RUN_ID = "manual__2023-01-01T00:00:00+00:00"


def silver_report(days=None, flags=None):
    days = days or [
        {"trip_date": "2023-01-01", "bronze": 600, "clean": 600, "rejected": 0, "balanced": True},
        {"trip_date": "2023-01-02", "bronze": 400, "clean": 396, "rejected": 4, "balanced": True},
    ]
    clean = sum(day["clean"] for day in days)
    counts = {flag: {"true": clean, "false": 0} for flag, _ in FLAG_CHECKS.values()}
    counts["is_amount_outlier"] = {"true": 0, "false": clean}
    for flag, (value, trips) in (flags or {}).items():
        counts[flag][value] = trips
    return {
        "layer": "silver",
        "run_id": RUN_ID,
        "status": "ok",
        "totals": {
            "bronze": sum(day["bronze"] for day in days),
            "clean": clean,
            "rejected": sum(day["rejected"] for day in days),
        },
        "days": days,
        "flags": counts,
    }


def store_with(report: dict) -> InMemoryStore:
    store = InMemoryStore()
    store.put_bytes(lake.report_key("silver", RUN_ID), json.dumps(report).encode())
    return store


def by_name(checks):
    return {check["check"]: check for check in checks}


def test_clean_window_passes_every_check():
    checks = by_name(evaluate(silver_report(), QualitySettings()))

    assert set(checks) == {"reject_rate", "worst_day_reject_rate", *FLAG_CHECKS}
    assert all(check["passed"] for check in checks.values())
    assert checks["reject_rate"]["rate"] == pytest.approx(0.004)
    assert checks["worst_day_reject_rate"]["trip_date"] == "2023-01-02"
    assert checks["worst_day_reject_rate"]["rate"] == pytest.approx(0.01)


def test_one_bad_day_fails_even_when_the_window_rate_is_low():
    days = [
        {"trip_date": f"2023-01-{n:02d}", "bronze": 1000, "clean": 1000, "rejected": 0}
        for n in range(1, 30)
    ] + [{"trip_date": "2023-01-30", "bronze": 1000, "clean": 900, "rejected": 100}]
    checks = by_name(evaluate(silver_report(days=days), QualitySettings()))

    assert checks["reject_rate"]["passed"]
    assert not checks["worst_day_reject_rate"]["passed"]
    assert checks["worst_day_reject_rate"]["trip_date"] == "2023-01-30"


def test_flag_rates_use_the_bad_side_of_each_flag():
    report = silver_report(
        flags={"is_distance_valid": ("false", 300), "is_amount_outlier": ("true", 5)}
    )
    checks = by_name(evaluate(report, QualitySettings()))

    assert checks["invalid_distance"]["trips"] == 300
    assert not checks["invalid_distance"]["passed"]
    assert checks["amount_outlier"]["trips"] == 5
    assert not checks["amount_outlier"]["passed"]
    assert checks["unknown_pickup"]["passed"]


def test_a_rate_equal_to_the_limit_passes():
    limits = QualitySettings(max_reject_rate=0.004)

    assert by_name(evaluate(silver_report(), limits))["reject_rate"]["passed"]


def test_days_without_trips_do_not_count_as_rejected():
    days = [
        {"trip_date": "2023-01-01", "bronze": 0, "clean": 0, "rejected": 0},
        {"trip_date": "2023-01-02", "bronze": 100, "clean": 100, "rejected": 0},
    ]
    checks = by_name(evaluate(silver_report(days=days), QualitySettings()))

    assert checks["worst_day_reject_rate"]["trip_date"] == "2023-01-02"
    assert all(check["passed"] for check in checks.values())


def test_passing_gate_writes_its_report():
    store = store_with(silver_report())

    report = run_gate(store, RUN_ID, QualitySettings())

    assert report["status"] == "passed"
    assert report["failed_checks"] == []
    assert json.loads(store.get_bytes(report_key(RUN_ID))) == report


def test_failing_gate_raises_after_writing_its_report():
    store = store_with(silver_report(flags={"is_pickup_area_known": ("false", 500)}))

    with pytest.raises(QualityGateError, match="unknown_pickup 50.20% > 15.00%"):
        run_gate(store, RUN_ID, QualitySettings())

    written = json.loads(store.get_bytes(report_key(RUN_ID)))
    assert written["status"] == "failed"
    assert written["failed_checks"] == ["unknown_pickup"]


def test_gate_that_is_not_enforced_only_warns(caplog):
    store = store_with(silver_report(flags={"is_pickup_area_known": ("false", 500)}))

    report = run_gate(store, RUN_ID, QualitySettings(), enforce=False)

    assert report["status"] == "warned"
    assert report["enforced"] is False
    assert "unknown_pickup" in caplog.text


def test_missing_silver_report_fails():
    with pytest.raises(MissingSilverReportError):
        run_gate(InMemoryStore(), RUN_ID, QualitySettings())
