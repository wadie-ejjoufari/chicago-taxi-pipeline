from __future__ import annotations

import logging
from datetime import date, datetime, timedelta

from airflow.decorators import dag, task
from airflow.exceptions import AirflowFailException
from airflow.models.param import Param

DEFAULT_START = "2023-01-01"
DEFAULT_END = "2023-04-01"
MAX_DAYS = 366
PARALLEL_DOWNLOADS = 4

log = logging.getLogger(__name__)


def run_spark_job(job, layer: str, days: list[str], run_id: str, fatal: tuple) -> dict:
    from taxi_pipeline.settings import Settings
    from taxi_pipeline.spark import build_spark
    from taxi_pipeline.storage import S3Store

    settings = Settings.from_env()
    spark = build_spark(settings, f"{layer}-{run_id}")
    try:
        return job(
            spark,
            S3Store(settings.s3),
            f"s3a://{settings.s3.bucket}",
            [date.fromisoformat(day) for day in days],
            run_id,
        )
    except fatal as exc:
        raise AirflowFailException(str(exc)) from exc
    finally:
        spark.stop()


@dag(
    dag_id="chicago_taxi_pipeline",
    schedule=None,
    start_date=datetime(2023, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["taxi"],
    params={
        "start_date": Param(DEFAULT_START, type="string", format="date"),
        "end_date": Param(DEFAULT_END, type="string", format="date", description="exclusive"),
        "force_download": Param(False, type="boolean"),
        "enforce_quality_gate": Param(
            True, type="boolean", description="false logs quality breaches without failing"
        ),
    },
    default_args={
        "retries": 2,
        "retry_delay": timedelta(seconds=30),
        "retry_exponential_backoff": True,
    },
)
def chicago_taxi_pipeline():
    @task(retries=0)
    def plan_days(params: dict | None = None) -> list[str]:
        try:
            start = date.fromisoformat(params["start_date"])
            end = date.fromisoformat(params["end_date"])
        except (KeyError, TypeError, ValueError) as exc:
            raise AirflowFailException(f"invalid start_date/end_date params: {exc}") from exc
        if end <= start:
            raise AirflowFailException(f"end_date {end} must be after start_date {start}")
        span = (end - start).days
        if span > MAX_DAYS:
            raise AirflowFailException(f"window of {span} days exceeds the {MAX_DAYS}-day limit")
        days = [(start + timedelta(days=offset)).isoformat() for offset in range(span)]
        log.info("planned %d day(s): %s .. %s", len(days), days[0], days[-1])
        return days

    @task(max_active_tis_per_dagrun=PARALLEL_DOWNLOADS, execution_timeout=timedelta(minutes=20))
    def ingest_bronze_day(day: str, params: dict | None = None) -> dict:
        from dataclasses import asdict

        from taxi_pipeline.ingest.bronze import ingest_day
        from taxi_pipeline.ingest.soda import SodaClient, SodaClientError, SodaSchemaError
        from taxi_pipeline.settings import Settings
        from taxi_pipeline.storage import S3Store

        settings = Settings.from_env()
        store = S3Store(settings.s3)
        store.ensure_bucket()
        try:
            result = ingest_day(
                date.fromisoformat(day),
                SodaClient.from_settings(settings.soda),
                store,
                force=bool(params.get("force_download", False)),
            )
        except (SodaClientError, SodaSchemaError) as exc:
            raise AirflowFailException(str(exc)) from exc
        return asdict(result)

    @task
    def bronze_summary(results: list[dict]) -> dict:
        results = list(results)
        summary = {
            "days": len(results),
            "rows": sum(r["rows"] for r in results),
            "ingested": sum(r["status"] == "ingested" for r in results),
            "skipped": sum(r["status"] == "skipped" for r in results),
        }
        log.info("bronze summary: %s", summary)
        return summary

    @task(execution_timeout=timedelta(minutes=45))
    def build_silver(days: list[str], run_id: str | None = None) -> dict:
        from taxi_pipeline.silver.job import (
            MissingBronzeError,
            SilverReconciliationError,
            report_key,
            run_silver,
        )

        report = run_spark_job(
            run_silver, "silver", days, run_id, (MissingBronzeError, SilverReconciliationError)
        )
        return {
            "status": report["status"],
            "totals": report["totals"],
            "reject_reasons": report["reject_reasons"],
            "report_key": report_key(run_id),
        }

    @task(execution_timeout=timedelta(minutes=5))
    def check_quality(run_id: str | None = None, params: dict | None = None) -> dict:
        from taxi_pipeline.quality_gate import (
            MissingSilverReportError,
            QualityGateError,
            report_key,
            run_gate,
        )
        from taxi_pipeline.settings import Settings
        from taxi_pipeline.storage import S3Store

        settings = Settings.from_env()
        try:
            report = run_gate(
                S3Store(settings.s3),
                run_id,
                settings.quality,
                enforce=bool(params.get("enforce_quality_gate", True)),
            )
        except (MissingSilverReportError, QualityGateError) as exc:
            raise AirflowFailException(str(exc)) from exc
        return {
            "status": report["status"],
            "failed_checks": report["failed_checks"],
            "report_key": report_key(run_id),
        }

    @task(execution_timeout=timedelta(minutes=30))
    def build_gold(days: list[str], run_id: str | None = None) -> dict:
        from taxi_pipeline.gold.job import GoldReconciliationError, report_key, run_gold

        report = run_spark_job(run_gold, "gold", days, run_id, (GoldReconciliationError,))
        return {
            "status": report["status"],
            "silver": report["silver"],
            "rows": {check["table"]: check["rows"] for check in report["tables"]},
            "report_key": report_key(run_id),
        }

    @task(execution_timeout=timedelta(minutes=15))
    def publish_postgres(days: list[str], run_id: str | None = None) -> dict:
        import psycopg2

        from taxi_pipeline.publish.postgres import PublishError, connect, run_publish
        from taxi_pipeline.settings import Settings
        from taxi_pipeline.storage import S3Store

        settings = Settings.from_env()
        conn = connect(settings.analytics_db)
        try:
            return run_publish(
                S3Store(settings.s3),
                conn,
                [date.fromisoformat(day) for day in days],
                run_id,
                reader=settings.analytics_db.reader_user,
            )
        except (PublishError, psycopg2.IntegrityError, psycopg2.DataError) as exc:
            raise AirflowFailException(str(exc)) from exc
        finally:
            conn.close()

    days = plan_days()
    bronze = bronze_summary(ingest_bronze_day.expand(day=days))
    gate = check_quality()
    bronze >> build_silver(days) >> gate >> build_gold(days) >> publish_postgres(days)


chicago_taxi_pipeline()
