from pathlib import Path

import pytest
from airflow.models import DagBag

DAGS_DIR = Path(__file__).resolve().parents[1] / "dags"


@pytest.fixture(scope="session")
def dag_bag() -> DagBag:
    return DagBag(dag_folder=str(DAGS_DIR), include_examples=False)


def test_dags_import_without_errors(dag_bag):
    assert dag_bag.import_errors == {}


def test_expected_dags_are_loaded(dag_bag):
    assert {"smoke_spark_s3", "chicago_taxi_pipeline"} <= set(dag_bag.dags)


def test_dags_do_not_catch_up(dag_bag):
    for dag_id, dag in dag_bag.dags.items():
        assert dag.catchup is False, dag_id


def test_pipeline_defaults_to_q1_2023(dag_bag):
    params = dag_bag.dags["chicago_taxi_pipeline"].params

    assert params["start_date"] == "2023-01-01"
    assert params["end_date"] == "2023-04-01"
    assert params["force_download"] is False


def test_silver_runs_after_bronze_is_complete(dag_bag):
    dag = dag_bag.dags["chicago_taxi_pipeline"]

    assert dag.get_task("build_silver").upstream_task_ids == {"plan_days", "bronze_summary"}


def test_quality_gate_runs_between_silver_and_gold(dag_bag):
    dag = dag_bag.dags["chicago_taxi_pipeline"]

    assert dag.get_task("check_quality").upstream_task_ids == {"build_silver"}
    assert dag.get_task("build_gold").upstream_task_ids == {"plan_days", "check_quality"}


def test_quality_gate_is_enforced_by_default(dag_bag):
    assert dag_bag.dags["chicago_taxi_pipeline"].params["enforce_quality_gate"] is True


def test_publish_runs_after_gold(dag_bag):
    dag = dag_bag.dags["chicago_taxi_pipeline"]

    assert dag.get_task("publish_postgres").upstream_task_ids == {"plan_days", "build_gold"}


def plan(dag_bag, start, end):
    task = dag_bag.dags["chicago_taxi_pipeline"].get_task("plan_days")
    return task.python_callable(params={"start_date": start, "end_date": end})


def test_plan_days_is_end_exclusive(dag_bag):
    assert plan(dag_bag, "2023-01-30", "2023-02-02") == ["2023-01-30", "2023-01-31", "2023-02-01"]


def test_default_window_has_90_days(dag_bag):
    assert len(plan(dag_bag, "2023-01-01", "2023-04-01")) == 90


@pytest.mark.parametrize(
    ("start", "end"),
    [
        ("2023-01-05", "2023-01-02"),
        ("2023-01-02", "2023-01-02"),
        ("2023-13-01", "2023-01-02"),
        ("2022-01-01", "2023-06-01"),
    ],
)
def test_plan_days_rejects_bad_windows(dag_bag, start, end):
    from airflow.exceptions import AirflowFailException

    with pytest.raises(AirflowFailException):
        plan(dag_bag, start, end)
