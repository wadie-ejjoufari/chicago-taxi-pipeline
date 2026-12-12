from __future__ import annotations

from pyspark.sql import SparkSession

from taxi_pipeline.settings import Settings


def build_spark(settings: Settings, app_name: str) -> SparkSession:
    s3 = settings.s3
    return (
        SparkSession.builder.master(settings.spark.master)
        .appName(app_name)
        .config("spark.driver.memory", settings.spark.driver_memory)
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.ansi.enabled", "false")
        .config("spark.hadoop.fs.s3a.endpoint", s3.endpoint_url)
        .config("spark.hadoop.fs.s3a.access.key", s3.access_key)
        .config("spark.hadoop.fs.s3a.secret.key", s3.secret_key)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config(
            "spark.hadoop.fs.s3a.connection.ssl.enabled",
            str(s3.endpoint_url.startswith("https://")).lower(),
        )
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
        )
        .getOrCreate()
    )
