from __future__ import annotations

import json
import logging
from datetime import UTC, datetime

from taxi_pipeline import lake
from taxi_pipeline.settings import QualitySettings
from taxi_pipeline.storage import ObjectStore

LAYER = "gate"
FLAG_CHECKS = {
    "invalid_duration": ("is_duration_valid", "false"),
    "invalid_distance": ("is_distance_valid", "false"),
    "invalid_end": ("is_end_valid", "false"),
    "implausible_speed": ("is_speed_plausible", "false"),
    "amount_outlier": ("is_amount_outlier", "true"),
    "inconsistent_amount": ("is_amount_consistent", "false"),
    "unknown_pickup": ("is_pickup_area_known", "false"),
}

log = logging.getLogger(__name__)


class MissingSilverReportError(RuntimeError):
    pass


class QualityGateError(RuntimeError):
    pass


def report_key(run_id: str) -> str:
    return lake.report_key(LAYER, run_id)


def _rate(part: int, whole: int) -> float:
    return part / whole if whole else 0.0


def _check(name: str, trips: int, rate: float, limit: float, **extra) -> dict:
    return {"check": name, "trips": trips, "rate": rate, "max_rate": limit, **extra}


def evaluate(silver: dict, limits: QualitySettings) -> list[dict]:
    totals = silver["totals"]
    checks = [
        _check(
            "reject_rate",
            totals["rejected"],
            _rate(totals["rejected"], totals["bronze"]),
            limits.max_reject_rate,
        )
    ]
    days = [day for day in silver["days"] if day["bronze"]]
    if days:
        worst = max(days, key=lambda day: _rate(day["rejected"], day["bronze"]))
        checks.append(
            _check(
                "worst_day_reject_rate",
                worst["rejected"],
                _rate(worst["rejected"], worst["bronze"]),
                limits.max_day_reject_rate,
                trip_date=worst["trip_date"],
            )
        )
    for name, (flag, bad_value) in FLAG_CHECKS.items():
        trips = silver["flags"][flag][bad_value]
        checks.append(
            _check(name, trips, _rate(trips, totals["clean"]), limits.max_flag_rates[name])
        )
    for check in checks:
        check["passed"] = check["rate"] <= check["max_rate"]
    return checks


def run_gate(store: ObjectStore, run_id: str, limits: QualitySettings, enforce: bool = True) -> dict:
    silver_key = lake.report_key("silver", run_id)
    if not store.exists(silver_key):
        raise MissingSilverReportError(f"no silver report for run {run_id} at {silver_key}")
    checks = evaluate(json.loads(store.get_bytes(silver_key)), limits)
    failed = [check for check in checks if not check["passed"]]
    if not failed:
        status = "passed"
    else:
        status = "failed" if enforce else "warned"
    report = {
        "layer": LAYER,
        "run_id": run_id,
        "generated_at": datetime.now(UTC).isoformat(),
        "status": status,
        "enforced": enforce,
        "failed_checks": [check["check"] for check in failed],
        "checks": checks,
    }
    lake.write_report(store, LAYER, run_id, report)

    summary = "; ".join(
        f"{check['check']} {check['rate']:.2%} > {check['max_rate']:.2%}" for check in failed
    )
    if failed and enforce:
        raise QualityGateError(f"quality gate failed: {summary}")
    if failed:
        log.warning("quality gate breached but not enforced: %s", summary)
    else:
        log.info("quality gate passed: %d checks", len(checks))
    return report
