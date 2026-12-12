import os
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
        from pyspark.sql import SparkSession

        spark = (
            SparkSession.builder.master("local[*]")
            .appName("smoke_spark_s3")
            .config("spark.ui.enabled", "false")
            .config("spark.driver.memory", "1g")
            .config("spark.hadoop.fs.s3a.endpoint", os.environ["S3_ENDPOINT_URL"])
            .config("spark.hadoop.fs.s3a.access.key", os.environ["S3_ACCESS_KEY"])
            .config("spark.hadoop.fs.s3a.secret.key", os.environ["S3_SECRET_KEY"])
            .config("spark.hadoop.fs.s3a.path.style.access", "true")
            .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
            .config(
                "spark.hadoop.fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
            )
            .getOrCreate()
        )
        try:
            path = f"s3a://{os.environ['LAKE_BUCKET']}/_smoke/spark_s3"
            spark.range(ROWS).write.mode("overwrite").parquet(path)
            count = spark.read.parquet(path).count()
            if count != ROWS:
                raise ValueError(f"expected {ROWS} rows at {path}, read {count}")
            return count
        finally:
            spark.stop()

    spark_s3_roundtrip()


smoke_spark_s3()
