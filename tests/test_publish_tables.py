import pytest

from spark_frames import silver_frame
from taxi_pipeline.gold.job import build_marts
from taxi_pipeline.gold.zones import zone_frame
from taxi_pipeline.publish.semantic import VIEWS, semantic_statements
from taxi_pipeline.publish.tables import MARTS, MARTS_BY_NAME, Catalog, ddl


def test_postgres_tables_match_the_gold_parquet_columns(spark):
    zones = zone_frame(spark)
    marts = build_marts(silver_frame(spark, []), zones)

    assert MARTS_BY_NAME["dim_zone"].column_names == tuple(zones.columns)
    for name, frame in marts.items():
        assert MARTS_BY_NAME[name].column_names == tuple(frame.columns), name


def test_every_gold_table_is_published():
    assert {table.name for table in MARTS} == {
        "dim_zone",
        "agg_daily",
        "agg_zone_daily",
        "agg_hourly",
        "agg_payment_daily",
    }
    assert MARTS[0].name == "dim_zone"


def test_ddl_uses_the_catalog_schemas():
    statements = ddl(Catalog(mart="t_mart", ops="t_ops"))

    assert statements[:2] == [
        "CREATE SCHEMA IF NOT EXISTS t_mart",
        "CREATE SCHEMA IF NOT EXISTS t_ops",
    ]
    assert any("REFERENCES t_mart.dim_zone (community_area)" in s for s in statements)
    assert all("{mart}" not in s for s in statements)
    assert sum(s.startswith("CREATE TABLE IF NOT EXISTS t_ops.") for s in statements) == 2


@pytest.mark.parametrize("schema", ["Mart", "mart;select 1", "", "1mart", "a" * 64])
def test_catalog_rejects_unsafe_schema_names(schema):
    with pytest.raises(ValueError, match="invalid schema name"):
        Catalog(mart=schema)


def test_semantic_views_read_only_from_the_catalog_schemas():
    catalog = Catalog(mart="t_mart", ops="t_ops", bi="t_bi")
    statements = semantic_statements(catalog, None)
    creates = [sql for sql, _ in statements if sql.startswith("CREATE VIEW")]

    assert len(creates) == len(VIEWS)
    for sql in creates:
        assert " mart." not in sql and " ops." not in sql
        assert "{" not in sql


def test_semantic_grants_only_when_a_reader_is_given():
    catalog = Catalog()

    assert not any("GRANT" in sql for sql, _ in semantic_statements(catalog, None))
    assert semantic_statements(catalog, "bi_reader")[-1][0] == (
        'GRANT SELECT ON ALL TABLES IN SCHEMA bi TO "bi_reader"'
    )
    with pytest.raises(ValueError, match="invalid reader role"):
        semantic_statements(catalog, 'x" TO PUBLIC; --')
