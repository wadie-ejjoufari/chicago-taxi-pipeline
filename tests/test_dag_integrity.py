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
    assert "smoke_spark_s3" in dag_bag.dags


def test_dags_do_not_catch_up(dag_bag):
    for dag_id, dag in dag_bag.dags.items():
        assert dag.catchup is False, dag_id
