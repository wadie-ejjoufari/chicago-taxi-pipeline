from datetime import datetime

from airflow.decorators import dag, task

ROWS = 1000


@dag(
    dag_id="smoke_spark_s3",
    schedule=None,
    start_date=datetime(2023, 1, 1),
    catchup=False,
    tags=["smoke"],
)
def smoke_spark_s3():
    @task
    def spark_s3_roundtrip() -> int:
        from taxi_pipeline.settings import Settings
        from taxi_pipeline.spark import build_spark

        settings = Settings.from_env()
        spark = build_spark(settings, "smoke_spark_s3")
        try:
            path = f"s3a://{settings.s3.bucket}/_smoke/spark_s3"
            spark.range(ROWS).write.mode("overwrite").parquet(path)
            count = spark.read.parquet(path).count()
            if count != ROWS:
                raise ValueError(f"expected {ROWS} rows at {path}, read {count}")
            return count
        finally:
            spark.stop()

    spark_s3_roundtrip()


smoke_spark_s3()
