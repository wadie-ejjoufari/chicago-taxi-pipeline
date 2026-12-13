# Configuration

[Français](configuration.md) · **English** · [back to the README](../README.en.md)

Every variable has a default, and [`.env.example`](../.env.example) lists them all.

| Variable | Default | Purpose |
|---|---|---|
| `SODA_BASE_URL` | `https://data.cityofchicago.org/resource/wrvz-psew` | SODA endpoint of the dataset |
| `SODA_APP_TOKEN` | empty | Optional SODA app token (higher rate limit) |
| `SODA_PAGE_SIZE` | 50000 | Rows per page (50,000 max) |
| `SODA_TIMEOUT_SECONDS`, `SODA_COUNT_TIMEOUT_SECONDS`, `SODA_MAX_ATTEMPTS` | 120, 60, 5 | Timeouts and number of attempts |
| `POSTGRES_USER`, `POSTGRES_PASSWORD`, `POSTGRES_DB` | airflow | Airflow metadata database |
| `AIRFLOW_ADMIN_USER`, `AIRFLOW_ADMIN_PASSWORD` | admin, admin | Airflow account |
| `AIRFLOW_FERNET_KEY`, `AIRFLOW_WEBSERVER_SECRET_KEY` | development values | Encryption of Airflow connections and sessions |
| `MINIO_ROOT_USER`, `MINIO_ROOT_PASSWORD`, `LAKE_BUCKET` | minioadmin, minioadmin, lake | Data lake |
| `SPARK_MASTER`, `SPARK_DRIVER_MEMORY` | `local[*]`, 1g | Spark master and driver memory for the silver and gold tasks |
| `ANALYTICS_DB_*`, `BI_DB_USER`, `BI_DB_PASSWORD` | analytics, bi_reader | Exposure database and read-only role |
| `QUALITY_MAX_REJECT_RATE`, `QUALITY_MAX_DAY_REJECT_RATE` | 0.01, 0.05 | Maximum share of rejects, over the window and on the worst day |
| `QUALITY_MAX_<CHECK>_RATE` | see [the quality gate](layers.en.md#quality-gate) | Maximum share of clean trips hit by each flag, for example `QUALITY_MAX_UNKNOWN_PICKUP_RATE` |
| `*_HOST_PORT` | 8080, 9000, 9001, 5433, 8501 | Ports published on 127.0.0.1 |

The default secrets are for local use only.
