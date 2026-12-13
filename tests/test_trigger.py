import argparse
from datetime import UTC, date, datetime

import pytest

from taxi_pipeline.trigger import (
    ApiError,
    _error_detail,
    build_conf,
    failed_tasks,
    new_run_id,
    parse_args,
    run,
    summarize_states,
    wait_until_ready,
)


class FakeApi:
    def __init__(
        self,
        run_states,
        task_states=None,
        import_errors=(),
        dag_ready_after=0,
        ready_error_status=0,
        poll_errors=0,
    ):
        self.run_states = list(run_states)
        self.ready_error_status = ready_error_status
        self.poll_errors = poll_errors
        self.task_states = task_states or [{"task_id": "plan_days", "state": "success"}]
        self.import_errors = list(import_errors)
        self.dag_ready_after = dag_ready_after
        self.calls = []

    def call(self, method, path, body=None):
        self.calls.append((method, path, body))
        if path == "/dags/chicago_taxi_pipeline" and method == "GET":
            if self.dag_ready_after:
                self.dag_ready_after -= 1
                raise ApiError(self.ready_error_status, "not ready")
            return {"is_paused": True}
        if path == "/importErrors":
            return {"import_errors": self.import_errors}
        if path.endswith("/taskInstances?limit=1000"):
            return {"task_instances": self.task_states}
        if "/xcomEntries/" in path:
            return {"value": {"status": "ok"}}
        if method == "GET" and "/dagRuns/" in path:
            if self.poll_errors:
                self.poll_errors -= 1
                raise ApiError(0, "connection reset")
            state = self.run_states.pop(0) if len(self.run_states) > 1 else self.run_states[0]
            return {"state": state}
        return {}


def args(**overrides):
    values = {
        "start": date(2023, 1, 2),
        "end": date(2023, 1, 5),
        "force": False,
        "quality_warn_only": False,
        "timeout": 30,
        "ready_timeout": 30,
        "poll_seconds": 0,
        "ui_url": "http://localhost:8080",
    }
    return argparse.Namespace(**{**values, **overrides})


def test_defaults_are_the_q1_2023_window():
    parsed = parse_args([])

    assert build_conf(parsed.start, parsed.end, parsed.force) == {
        "start_date": "2023-01-01",
        "end_date": "2023-04-01",
        "force_download": False,
        "enforce_quality_gate": True,
    }


def test_quality_gate_can_be_set_to_warn_only():
    parsed = parse_args(["--quality-warn-only"])

    assert parsed.quality_warn_only is True
    assert build_conf(parsed.start, parsed.end, False, False)["enforce_quality_gate"] is False


def test_window_must_not_be_empty():
    with pytest.raises(ValueError, match="must be after"):
        build_conf(date(2023, 1, 2), date(2023, 1, 2), False)


def test_run_id_is_timestamped():
    assert new_run_id(datetime(2026, 12, 13, 9, 5, 7, tzinfo=UTC)) == "make__20261213T090507Z"


def test_state_summary_and_failed_tasks():
    tis = [
        {"task_id": "ingest_bronze_day", "map_index": 0, "state": "success"},
        {"task_id": "ingest_bronze_day", "map_index": 1, "state": "failed"},
        {"task_id": "build_silver", "map_index": -1, "state": "upstream_failed"},
        {"task_id": "build_gold", "map_index": -1, "state": None},
    ]

    assert summarize_states(tis) == "failed 1, none 1, success 1, upstream_failed 1"
    assert failed_tasks(tis) == [
        "build_silver (upstream_failed)",
        "ingest_bronze_day[1] (failed)",
    ]


def test_waits_for_the_api_then_returns_the_dag():
    api = FakeApi(["success"], dag_ready_after=2)
    naps = []

    assert wait_until_ready(api, 60, sleep=naps.append) == {"is_paused": True}
    assert naps == [5, 5]


def test_import_errors_stop_before_triggering():
    api = FakeApi(["success"], import_errors=[{"filename": "/opt/airflow/dags/broken.py"}])

    with pytest.raises(SystemExit, match="broken.py"):
        wait_until_ready(api, 60, sleep=lambda _: None)


def test_gives_up_when_the_api_never_answers():
    api = FakeApi(["success"], dag_ready_after=10**6)
    ticks = iter(range(0, 1000, 5))

    with pytest.raises(SystemExit, match="not ready after 20s"):
        wait_until_ready(api, 20, sleep=lambda _: None, clock=lambda: next(ticks))


def test_error_detail_falls_back_to_the_title():
    body = b'{"detail": null, "status": 403, "title": "Forbidden"}'

    assert _error_detail(body) == "Forbidden"


def test_rejected_credentials_stop_at_once():
    api = FakeApi(["success"], dag_ready_after=10**6, ready_error_status=401)
    naps = []

    with pytest.raises(SystemExit, match="AIRFLOW_ADMIN_PASSWORD"):
        wait_until_ready(api, 300, sleep=naps.append)
    assert naps == []


def test_transient_api_errors_while_polling_are_retried(capsys):
    api = FakeApi(["running", "success"], poll_errors=2)

    assert run(args(), api) == 0
    assert capsys.readouterr().err.count("retrying") == 2


def test_losing_the_api_while_polling_leaves_the_run_going(capsys):
    api = FakeApi(["running"], poll_errors=10**6)

    assert run(args(), api) == 2
    assert "keeps going" in capsys.readouterr().err


def test_successful_run_unpauses_triggers_and_reports(capsys):
    api = FakeApi(["queued", "running", "success"])

    assert run(args(force=True), api) == 0

    methods = [(method, path) for method, path, _ in api.calls]
    assert ("PATCH", "/dags/chicago_taxi_pipeline") in methods
    trigger = next(body for method, path, body in api.calls if method == "POST")
    assert trigger["conf"] == {
        "start_date": "2023-01-02",
        "end_date": "2023-01-05",
        "force_download": True,
        "enforce_quality_gate": True,
    }
    assert trigger["dag_run_id"].startswith("make__")
    out = capsys.readouterr().out
    assert "succeeded" in out
    assert "publish_postgres: {'status': 'ok'}" in out


def test_failed_run_lists_the_failed_tasks(capsys):
    tis = [{"task_id": "build_gold", "map_index": -1, "state": "failed"}]
    api = FakeApi(["running", "failed"], task_states=tis)

    assert run(args(), api) == 1
    assert "build_gold (failed)" in capsys.readouterr().err


def test_timeout_leaves_the_run_going(capsys):
    api = FakeApi(["running"])

    assert run(args(timeout=0), api) == 2
    assert "keeps running" in capsys.readouterr().err
