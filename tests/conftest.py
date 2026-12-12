import pytest

from fakes import InMemoryStore, LocalStore


@pytest.fixture
def store() -> InMemoryStore:
    return InMemoryStore()


@pytest.fixture
def lake(tmp_path):
    return LocalStore(tmp_path), tmp_path.as_uri()


@pytest.fixture(scope="session")
def spark():
    from taxi_pipeline.settings import Settings
    from taxi_pipeline.spark import build_spark

    session = build_spark(Settings.from_env({"SPARK_MASTER": "local[2]"}), "taxi-pipeline-tests")
    session.conf.set("spark.sql.shuffle.partitions", "2")
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()
