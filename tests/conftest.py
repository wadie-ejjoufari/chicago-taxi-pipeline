import uuid

import pytest

from fakes import PUBLISHED_DAYS, InMemoryStore, LocalStore, seed_bronze, trips_on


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


@pytest.fixture
def pg():
    import psycopg2

    from taxi_pipeline.publish.postgres import connect
    from taxi_pipeline.publish.tables import Catalog
    from taxi_pipeline.settings import Settings

    try:
        conn = connect(Settings.from_env().analytics_db)
    except psycopg2.OperationalError as exc:
        pytest.skip(f"analytics postgres not reachable: {str(exc).strip()[:80]}")
    suffix = uuid.uuid4().hex[:8]
    catalog = Catalog(mart=f"t{suffix}_mart", ops=f"t{suffix}_ops", bi=f"t{suffix}_bi")
    yield conn, catalog
    conn.rollback()
    with conn, conn.cursor() as cur:
        for schema in (catalog.bi, catalog.mart, catalog.ops):
            cur.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
    conn.close()


@pytest.fixture(scope="module")
def gold_lake(spark, tmp_path_factory):
    from taxi_pipeline.gold.job import run_gold
    from taxi_pipeline.quality_gate import run_gate
    from taxi_pipeline.settings import QualitySettings
    from taxi_pipeline.silver.job import run_silver

    day_1, day_2 = PUBLISHED_DAYS
    root = tmp_path_factory.mktemp("lake")
    store = LocalStore(root)
    seed_bronze(store, day_1, [trips_on(day_1, 3) + trips_on(day_1, 1, prefix="x", fare="bad")])
    seed_bronze(store, day_2, [trips_on(day_2, 2, pickup_community_area="32", payment_type="")])
    run_silver(spark, store, root.as_uri(), list(PUBLISHED_DAYS), "run-1")
    run_gate(store, "run-1", QualitySettings(), enforce=False)
    run_gold(spark, store, root.as_uri(), list(PUBLISHED_DAYS), "run-1")
    return store
