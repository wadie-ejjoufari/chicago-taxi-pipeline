# Chicago Taxi Trips: medallion pipeline

[Français](README.md) · **English**

[![ci](https://github.com/wadie-ejjoufari/chicago-taxi-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/wadie-ejjoufari/chicago-taxi-pipeline/actions/workflows/ci.yml)

An end-to-end data pipeline on the public [Chicago Taxi Trips](https://data.cityofchicago.org/Transportation/Taxi-Trips-2013-2023-/wrvz-psew) dataset. It downloads trips from the SODA API and lands them in an S3 data lake (MinIO) as bronze, silver and gold layers with PySpark. It then exposes the aggregates in PostgreSQL and a Streamlit dashboard. Airflow orchestrates it, and everything runs locally with Docker Compose.

By default it processes **Q1 2023**: 1,446,439 trips and USD 36.95M of revenue, reconciled at every layer. On a 4-vCPU VM the full DAG takes about 9 minutes, 5 of which are spent downloading.

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/img/dashboard-dark.png">
    <img src="docs/img/dashboard-light.png" alt="Streamlit dashboard on Q1 2023: key figures, trips and revenue per day, top 10 pickup zones, payment types, hourly profile and data quality" width="760">
  </picture>
  <br>
  <em>The dashboard (http://localhost:8501) after <code>make run</code> on Q1 2023.</em>
</p>

## For reviewers

1. **Run**: `make run` processes Q1 2023 in about 12 minutes the first time (build, download, processing). `make quick` processes a single week, in about 4 minutes from scratch.
2. **Look**: the [dashboard](http://localhost:8501), the DAG in [Airflow](http://localhost:8080) (`admin` / `admin`), the lake layers in the [MinIO console](http://localhost:9001) (`minioadmin` / `minioadmin`).
3. **Read**: [the technical choices and their trade-offs](#technical-choices-and-trade-offs), [what was tested under failure](#reliability-re-runs-recovery-reconciliation), and [the definition of every KPI](docs/metrics.md).

## Contents

1. [Prerequisites](#prerequisites)
2. [Step-by-step launch](#step-by-step-launch)
3. [Data: period and download](#data-period-and-download)
4. [Architecture](#architecture)
5. [What each layer does](#what-each-layer-does)
6. [Reliability: re-runs, recovery, reconciliation](#reliability-re-runs-recovery-reconciliation)
7. [Technical choices and trade-offs](#technical-choices-and-trade-offs)
8. [What the data shows](#what-the-data-shows)
9. [Tests and code quality](#tests-and-code-quality)
10. [Configuration](#configuration)
11. [What I would do with more time](#what-i-would-do-with-more-time)
12. [Repository layout](#repository-layout)

## Prerequisites

- **Docker** with **Docker Compose v2.20 or later** (for `up --wait`). Tested with Docker 29 and Compose 2.40 on Linux x86_64.
- **GNU make**, recommended but optional (the equivalent commands are listed below).
- About **8 GB of RAM** and **10 GB of disk** free for Docker. The images take about 4 GB, and the quarter takes about 760 MB in MinIO.
- **Outbound Internet access** to `data.cityofchicago.org` (SODA API), plus Docker Hub, PyPI and Maven Central for the first build.
- Free ports on `127.0.0.1`: 8080 (Airflow), 9000 and 9001 (MinIO), 5433 (PostgreSQL), 8501 (dashboard). Each one can be changed in `.env`.

No Python is needed on the host: the trigger runs inside a container.

## Step-by-step launch

```bash
git clone https://github.com/wadie-ejjoufari/chicago-taxi-pipeline.git
cd chicago-taxi-pipeline
make run
```

`make run`:

1. builds the images and starts the stack (`docker compose up -d --build --wait`), waiting until every service is healthy;
2. waits for the Airflow API, stops if any DAG fails to import, then triggers `chicago_taxi_pipeline` on Q1 2023;
3. prints progress, then each stage's summary: bronze rows, silver reconciliation, quality gate, gold checks, published rows;
4. exits with 0 on success, 1 on failure (listing the failed tasks), and 2 on timeout.

Measured from a fresh clone on a 4-vCPU Linux VM: 82 s to build the images (base images already pulled), then 636 s for `make run`, 541 s of which are the DAG.

`.env` is optional because every variable has a default. To change a port or a password, copy `.env.example` to `.env` and edit it.

Then:

| What | Where | Credentials |
|---|---|---|
| Dashboard | http://localhost:8501 | none |
| Airflow | http://localhost:8080 | `admin` / `admin` |
| MinIO console (the data lake) | http://localhost:9001 | `minioadmin` / `minioadmin` |
| PostgreSQL, `analytics` database | `localhost:5433`, or `make psql` | `bi_reader` / `bi_reader` (read-only) |

### Other windows and commands

```bash
make quick                                  # first week of 2023 only (~1.5 min)
make run START=2023-02-01 END=2023-03-01    # any window, END exclusive, 366 days max
make run FORCE=true                         # re-download bronze days already present
make run QUALITY=warn                       # log quality gate breaches without failing
make test                                   # the whole test suite, in an isolated Compose project
make lint                                   # ruff check + format --check
make psql                                   # psql on the analytics database
make logs SERVICE=airflow-scheduler
make down                                   # stop the stack, keep the data
make clean                                  # stop the stack and delete volumes, lake and databases
make help
```

### Without make

```bash
docker compose up -d --build --wait
docker compose exec airflow-webserver python -m taxi_pipeline.trigger --start 2023-01-01 --end 2023-04-01
```

You can also trigger the `chicago_taxi_pipeline` DAG from the Airflow UI (*Trigger DAG w/ config*). Its parameters are `start_date`, `end_date` (exclusive), `force_download` and `enforce_quality_gate`.

> **Stack created before the `bi_reader` role existed.** PostgreSQL only runs its init scripts on an empty volume. If the dashboard cannot connect, run `make clean` and then `make run`.

## Data: period and download

- **Period**: from 2023-01-01 inclusive to 2023-04-01 exclusive (Q1 2023), on `trip_start_timestamp`. This is the default window of both the DAG and `make run`.
- **Volume**: 1,446,439 trips, about 650 MB of raw CSV.
- **The download is part of the pipeline.** The `ingest_bronze_day` task downloads each day of the window, four days in parallel, so there is no separate script to run. The result is reproducible: the same window gives the same rows, checked against the API's `count(*)`.

Each day is a series of paginated requests of this shape:

```bash
curl -G "https://data.cityofchicago.org/resource/wrvz-psew.csv" \
  --data-urlencode "\$select=trip_id,taxi_id,trip_start_timestamp,trip_end_timestamp,trip_seconds,trip_miles,pickup_census_tract,dropoff_census_tract,pickup_community_area,dropoff_community_area,fare,tips,tolls,extras,trip_total,payment_type,company,pickup_centroid_latitude,pickup_centroid_longitude,pickup_centroid_location,dropoff_centroid_latitude,dropoff_centroid_longitude,dropoff_centroid_location" \
  --data-urlencode "\$where=trip_start_timestamp >= '2023-01-02T00:00:00' AND trip_start_timestamp < '2023-01-03T00:00:00'" \
  --data-urlencode "\$order=trip_start_timestamp,trip_id" \
  --data-urlencode "\$limit=50000" \
  --data-urlencode "\$offset=0"
```

- The filter is a half-open interval per day, so no trip is counted twice.
- The order is total (`trip_id` breaks ties), which keeps `$offset` pagination stable.
- The column list is fixed, so the CSV header is the same on every page.

The busiest day of the quarter (2023-03-16) has 22,702 trips and fits in one page. An optional `SODA_APP_TOKEN` raises the API rate limit.

## Architecture

```mermaid
flowchart LR
    soda["SODA API<br/>Chicago Taxi Trips"]

    subgraph lake["MinIO · lake bucket"]
        direction LR
        bronze[("bronze<br/>raw CSV per day<br/>+ manifest")]
        silver[("silver<br/>typed, deduplicated Parquet<br/>+ rejects")]
        gate{"quality<br/>gate"}
        gold[("gold<br/>daily marts<br/>+ dim_zone")]
        reports[("ops/quality<br/>JSON reports")]
    end

    subgraph pg["PostgreSQL 16 · analytics"]
        direction TB
        mart[("mart<br/>gold tables")]
        opsdb[("ops<br/>reports, run history")]
        bi[["bi<br/>documented views"]]
    end

    subgraph use["Consumers"]
        direction TB
        dash["Streamlit<br/>dashboard"]
        sql["SQL / BI tool<br/>bi_reader role"]
    end

    soda -- "ingest_bronze_day<br/>1 task per day" --> bronze
    bronze -- "build_silver" --> silver
    silver -- "check_quality" --> gate
    gate -- "build_gold" --> gold
    gold -- "publish_postgres<br/>1 transaction" --> mart
    silver -.-> reports
    gate -.-> reports
    gold -.-> reports
    reports -. "publish_postgres" .-> opsdb
    mart --> bi
    opsdb --> bi
    bi --> dash
    bi --> sql
```

Each named arrow is a task of the Airflow DAG `chicago_taxi_pipeline` (Airflow 2.11, LocalExecutor); Spark runs inside the `build_silver` and `build_gold` tasks, in `local[*]`. Dotted arrows carry the quality reports.

### Data lake layout

```
lake/
├── bronze/taxi_trips/trip_date=2023-01-02/
│   ├── _manifest.json                        written last: the commit point
│   └── attempt=20261212T221500Z-1a2b3c/page-00000.csv
├── silver/taxi_trips/trip_date=2023-01-02/part-….parquet
├── silver/taxi_trips_rejected/trip_date=…/part-….parquet
├── gold/agg_daily/trip_date=…/          gold/agg_zone_daily/trip_date=…/
├── gold/agg_hourly/trip_date=…/         gold/agg_payment_daily/trip_date=…/
├── gold/dim_zone/part-….parquet
└── ops/quality/{silver,gold}/run_id=…/report.json
```

### Exposure in PostgreSQL

| Schema | Contents | Who reads it |
|---|---|---|
| `mart` | `dim_zone`, `agg_daily`, `agg_zone_daily`, `agg_hourly`, `agg_payment_daily` (primary keys, foreign key to `dim_zone`, CHECK constraints) | the owner, `analytics` |
| `ops` | `quality_reports` (silver and gold reports as jsonb), `publish_runs` | the owner, `analytics` |
| `bi` | 9 documented views: `daily_kpis`, `zone_daily`, `top_pickup_zones`, `hourly`, `hourly_profile`, `payment_daily`, `silver_quality_runs`, `pipeline_runs`, `data_coverage` | `bi_reader` (read-only, this schema only) |

Every view and column has a `COMMENT ON`, so `\d+ bi.daily_kpis` in `make psql` shows the definitions. The metrics are detailed in [docs/metrics.md](docs/metrics.md).

## What each layer does

### Bronze: raw, partitioned, untouched

For each day, the task:

1. queries `count(*)`;
2. downloads the CSV pages exactly as the API returns them into an `attempt=<id>` prefix, checking each page's header;
3. compares the total with `count(*)`;
4. writes `_manifest.json` last, with the keys, row counts, bytes and SHA-256 of every page, plus the source query;
5. only then deletes earlier attempts.

A day that is already present is skipped unless `force_download` is set. Even then, valid data is never deleted before its replacement is complete.

### Silver: typed, deduplicated, checked

Spark reads only the files listed in the manifests, with an explicit schema and `FAILFAST`.

- **Strict typing**: timestamps as `TIMESTAMP_NTZ` (Chicago local time); integers and amounts are validated with a regex before casting. `"7.6"` does not become `7` and `"47.004"` is not rounded: such values are rejected. Amounts are `decimal(10,2)`.
- **Rejects** go to their own table, with the list of reasons and the raw row:
  - missing id or start time;
  - unparseable value;
  - start outside the partition's day;
  - negative amount;
  - duplicate `trip_id`. Ties are broken deterministically: the earliest attempt, then the file, then the row hash.
- **Quality flags** stay on the clean rows; they never drop them:
  - duration from 1 s to 6 h;
  - distance above 0 and up to 100 miles;
  - end after start;
  - speed at most 80 mph;
  - amount of USD 1,000 or more;
  - total consistent with its components;
  - known pickup zone.
- **Reconciliation**: for each day, bronze = clean + rejected. Otherwise the task fails, after writing its report.

### Quality gate

The `check_quality` task reads the silver report, without Spark, and compares each rate with a limit. If a limit is exceeded, the run fails before gold, so nothing is published. The gate report (`ops/quality/gate/…`) lists each check with its value, its limit and its result. It is published to `ops.quality_reports`, and its status shows in `bi.pipeline_runs` and on the dashboard.

| Check | What it measures | Q1 2023 | Default limit |
|---|---|---|---|
| `reject_rate` | rejected rows / bronze rows, over the window | 0% | 1% |
| `worst_day_reject_rate` | the same rate, on the worst day | 0% | 5% |
| `invalid_duration` | clean trips with a missing or zero duration, or over 6 h | 2.07% | 5% |
| `invalid_distance` | distance missing, zero or over 100 miles | 10.67% | 20% |
| `invalid_end` | end missing or before the start | 0.003% | 1% |
| `implausible_speed` | over 80 mph | 0.08% | 1% |
| `amount_outlier` | fare or total of USD 1,000 or more | 0.002% | 0.1% |
| `inconsistent_amount` | total different from the sum of its components | 27.06% | 40% |
| `unknown_pickup` | unknown pickup zone | 6.06% | 15% |

Each limit is at least twice the Q1 value, so the gate catches a source that degrades, not normal noise. Each one can be set with an environment variable (see [Configuration](#configuration)). To explore another period without being blocked, `make run QUALITY=warn` (or the `enforce_quality_gate=false` param) logs the breaches, marks the gate `warned` and lets the run continue.

### Gold: business marts

| Table | Grain | Contents |
|---|---|---|
| `agg_daily` | day | trips, revenue (sum of `trip_total`), revenue without outliers, components, revenue per trip, average duration and distance, exclusion counts |
| `agg_zone_daily` | day × pickup zone | same metrics, rank among known zones, share of the day, an `Unknown` row |
| `agg_hourly` | day × hour | same metrics |
| `agg_payment_daily` | day × payment type | same metrics |
| `dim_zone` | zone | the 77 official community areas, from the City's dataset |

All tables share one definition of the metrics. Duration and distance averages only use trips that are valid for that measure. Before publishing, each table is checked against silver day by day: same trips, same revenue to the cent, no duplicate keys.

### Exposure

The publish step reads the window's gold data with `pyarrow`, without Spark. It then writes to PostgreSQL in **a single transaction**, under an advisory lock:

1. idempotent DDL;
2. column drift detection;
3. `dim_zone` upsert;
4. for each mart, `DELETE` then `INSERT` of the window's days only, followed by a check of the stored rows, trips and revenue;
5. the `bi` views and grants are recreated;
6. the quality reports and the run are recorded.

Any error rolls the whole thing back.

## Reliability: re-runs, recovery, reconciliation

| Situation | Verified behaviour |
|---|---|
| Re-running the same window | Bronze days already present are skipped. Silver, gold and Postgres replace exactly the window's partitions. Same numbers. |
| Two overlapping windows | Only the new window's days are replaced; the others stay as they are. |
| *Clear* of a single task in Airflow | Each task can be replayed on its own without errors. |
| SODA API slow or down | Retries on 429, 5xx, network errors and dropped responses, with exponential backoff, jitter and `Retry-After`. Fails immediately on other 4xx. |
| Crash during a forced download | The manifest still points to the previous, complete attempt, so valid data stays in place. The unfinished attempt is deleted by the day's next successful ingest. |
| Abnormal reject or flag rates | The quality gate fails before gold, naming each check that is over its limit, so nothing is published. Its report is written before the failure. |
| Rows lost between layers | The task fails (bronze ≠ clean + rejects, or gold ≠ silver), and the report is written before the failure. |
| Crash in the middle of the publish (tested: scheduler killed while the four marts were already rewritten in the open transaction) | Full rollback: the published rows are identical before and after. The automatic retry then publishes normally. |
| Scheduler killed mid-task (tested: `kill -9` during `build_silver`) | Docker restarts the container (`restart: unless-stopped`). Airflow spots the orphaned task after about 5 minutes without a heartbeat and retries it; the run then succeeds. |
| Invalid window (reversed, empty, more than 366 days) | Refused before any processing. |

The silver, gate and gold reports are in MinIO (`ops/quality/…`) and in Postgres (`ops.quality_reports`, `bi.silver_quality_runs`, `bi.pipeline_runs`). The dashboard shows them in its *Data quality* section.

## Technical choices and trade-offs

| Choice | Why | What it costs |
|---|---|---|
| **Airflow 2.11.2**, LocalExecutor | Well documented, with TaskFlow, *dynamic task mapping* for one task per day, and a REST API for the trigger. 2.11 is the last 2.x release. | The 2.x line is reaching end of maintenance, so Airflow 3 is the first planned upgrade. LocalExecutor is enough locally, not across several machines. |
| **PySpark 3.5.10 in `local[*]` inside the Airflow image** | Nothing extra to orchestrate: no cluster and no `docker exec` into another container, with one Spark session per task, stopped in a `finally`. Quick to start and robust. | Compute fits on one machine. Moving to a cluster (Spark standalone, Kubernetes, EMR) means changing `SPARK_MASTER` and shipping the jars; the job code stays the same. |
| **MinIO + Parquet** partitioned by `trip_date` | S3-compatible, and Parquet is read everywhere (Spark, pyarrow, DuckDB). Day partitions match the unit of recovery. | The lake has no ACID transactions. I replace them with manifests, delete-and-rewrite of the window's partitions, and reconciliation. Delta or Iceberg would be the next step. |
| **Bronze as raw CSV**, exactly as returned | True raw data that can be replayed and checked by SHA-256. Nothing is converted before silver. | Larger than Parquet: 644 MB of CSV against 112 MB in silver. Acceptable at this scale. |
| **One day = one unit** of download, recovery and replacement | Fine-grained recovery, simple parallelism, idempotent re-runs. | Many small tasks on long windows (a run is capped at 366 days). |
| **Flags rather than rejects** for plausible but doubtful values | A paid trip is never lost, and every exclusion is visible and counted. | Each KPI has to state which trips it uses. That is done in [docs/metrics.md](docs/metrics.md) and in the SQL comments. |
| **PostgreSQL + documented `bi` views** as the exposure layer | A standard SQL interface for BI, read-only access, and definitions that sit next to the data. | No REST API. The views are recreated on each publish, and the grants reapplied. |
| **Publish with pyarrow** rather than Spark JDBC | One transaction for every table, which Spark JDBC cannot do. No JVM; about 2 s. | The marts must fit in memory. They do: they grow with the number of days, not of trips. |
| **Postgres tables described in Python** | One source for the DDL, the INSERTs and drift detection. A test checks that they match the Parquet columns. | No migration tool: drift is detected and blocks the publish, but has to be migrated by hand. |
| **Streamlit** for the dashboard | Light, written in Python, and connected to the `bi` views like any BI tool. | Not an enterprise BI tool. Superset or Metabase would plug into the same views. |
| **Code installed in the images** (the `taxi_pipeline` package, the DAGs, the dashboard) | Self-contained images that run without the repository next to them. | Every code change needs a rebuild; `make up` and `make run` trigger it, and the cache keeps it to a few seconds. |
| **Pinned versions**: images by digest, packages, SHA-256-checked jars, Airflow constraints, a locked dashboard dependency tree | Reproducible builds and a clean `pip check`. | Upgrades are manual: change the pin, rebuild, rerun the tests. |
| **GitHub Actions CI** using the local commands | CI runs `make lint`, `make test` and `make quick`, exactly what a reviewer runs. | The images are rebuilt on every run, and the end-to-end job depends on the SODA API being up. |

## What the data shows

- **O'Hare** is the 2nd zone by pickups but the 1st by revenue: about a third of the quarter's revenue, from long trips to and from the airport. Near North Side is the busiest zone on 68 of the 90 days.
- **A constant USD 0.50 gap.** For about 27% of trips, `trip_total` is exactly USD 0.50 above fare + tips + tolls + extras, almost always for card or mobile payments. No column carries this amount. Revenue uses `trip_total`, so it includes the gap, and the `is_amount_consistent` flag marks these trips.
- **About 11% of trips report 0 miles.** They count towards trips and revenue, but not towards average distance.
- **Cash tips are almost never recorded**: the tip-to-fare ratio is 0.001 for cash against 0.225 for cards, so read it by payment type.
- **6% of trips have no pickup zone** (87,594), yet they carry 9% of revenue. They stay counted in an `Unknown` row instead of being dropped.
- **Local time without a time zone.** On 2023-03-12 (the switch to daylight saving time) there is no 2 a.m., so `agg_hourly` has 23 rows for that day.
- **Zero rejects in Q1 2023.** The source is well formed for this period; the quality issues show up in the flags, not in the rejects.
- **Demand peaks between 4 and 6 p.m.** on weekdays. The weekend curve is flatter and later.

## Tests and code quality

- `make test` runs **210 tests** in an isolated Compose project (`chicago-taxi-test`). It starts its own PostgreSQL on a random port and removes itself at the end, without touching the main stack. The tests cover:
  - unit: settings, the SODA client (retry matrix), bronze with an in-memory store, the quality gate, the trigger;
  - Spark: every reject reason, every flag, the duplicate tie-break, the midnight boundary, reconciliation, the marts, and the gold job on a real file system;
  - PostgreSQL: publishing, rollback, schema drift, documented views, `bi_reader` grants, the dashboard queries;
  - DAG integrity.
- The silver tests were checked by mutation: each bug deliberately introduced into the typing, reject and reconciliation rules makes the matching test fail.
- `make lint`: ruff (pycodestyle, pyflakes, isort, bugbear, pyupgrade, simplify) and formatting.
- **GitHub Actions CI**, on every pull request and on main: lint and Compose validation, then the test suite in the image, then an end-to-end `make quick` against the real API, checking the published data and the dashboard.
- The Git history is split into small commits, merged through pull requests.

## Configuration

Every variable has a default, and [`.env.example`](.env.example) lists them all.

| Variable | Default | Purpose |
|---|---|---|
| `SODA_APP_TOKEN` | empty | Optional SODA app token (higher rate limit) |
| `SODA_PAGE_SIZE` | 50000 | Rows per page (50,000 max) |
| `SODA_TIMEOUT_SECONDS`, `SODA_COUNT_TIMEOUT_SECONDS`, `SODA_MAX_ATTEMPTS` | 120, 60, 5 | Timeouts and number of attempts |
| `POSTGRES_USER`, `POSTGRES_PASSWORD`, `POSTGRES_DB` | airflow | Airflow metadata database |
| `AIRFLOW_ADMIN_USER`, `AIRFLOW_ADMIN_PASSWORD` | admin, admin | Airflow account |
| `AIRFLOW_FERNET_KEY`, `AIRFLOW_WEBSERVER_SECRET_KEY` | development values | Encryption of Airflow connections and sessions |
| `MINIO_ROOT_USER`, `MINIO_ROOT_PASSWORD`, `LAKE_BUCKET` | minioadmin, minioadmin, lake | Data lake |
| `ANALYTICS_DB_*`, `BI_DB_USER`, `BI_DB_PASSWORD` | analytics, bi_reader | Exposure database and read-only role |
| `QUALITY_MAX_REJECT_RATE`, `QUALITY_MAX_DAY_REJECT_RATE` | 0.01, 0.05 | Maximum share of rejects, over the window and on the worst day |
| `QUALITY_MAX_<CHECK>_RATE` | see [the quality gate](#quality-gate) | Maximum share of clean trips hit by each flag, for example `QUALITY_MAX_UNKNOWN_PICKUP_RATE` |
| `*_HOST_PORT` | 8080, 9000, 9001, 5433, 8501 | Ports published on 127.0.0.1 |

The default secrets are for local use only.

## What I would do with more time

1. **Move to Airflow 3**, and to Spark 4 at the same time, before the 2.x line reaches end of maintenance. This means revalidating the trigger (API v2) and the recovery tests.
2. **Faster and wider CI**: cache the images between runs, and run a nightly end-to-end job on a longer window.
3. **Secrets and resources**: managed secrets (Docker secrets, Vault) instead of `.env` with defaults, and memory and CPU limits per service.
4. **A finer quality gate**: check flags day by day too (only rejects are checked per day today), compare each day with a rolling average rather than a fixed limit, and alert on warnings.
5. **Delta Lake or Iceberg** for silver and gold: atomic writes, history, `MERGE`.
6. **Incremental scheduling**: a daily run on D-1 with catch-up, instead of manually triggered windows.
7. **Schema migrations** (Alembic or sqitch) instead of drift detection only.
8. **Observability**: StatsD metrics to Prometheus, alerts on failure, and data freshness tracked from `bi.data_coverage`.
9. **More business data**: dropoff zones, origin-destination matrices, companies, and weather joined in to explain demand.
10. **Test on macOS and arm64** (Docker Desktop). Everything was validated on Linux x86_64. The images are meant to be architecture-independent, but that is not verified.

## Repository layout

```
├── dags/
│   └── chicago_taxi_pipeline.py    the DAG: plan → bronze × N → silver → quality gate → gold → publish
├── src/taxi_pipeline/
│   ├── ingest/                     SODA client (pagination, retries), bronze (manifest)
│   ├── silver/                     schema, typing, rejects, flags, job and reconciliation
│   ├── gold/                       marts, dim_zone (CSV seed), job and checks
│   ├── publish/                    Postgres tables, bi views, transactional publish
│   ├── lake.py, storage.py         partition replacement, reports, S3 access
│   ├── quality_gate.py             quality gate over the silver report
│   ├── settings.py, spark.py       validated configuration, Spark session
│   └── trigger.py                  the trigger behind make run
├── dashboard/                      Streamlit app and its SQL queries
├── docker/                         Airflow and dashboard images, Postgres and MinIO init
├── docs/metrics.md                 metric definitions and data pitfalls
├── tests/                          210 tests (unit, Spark, Postgres, DAG)
├── docker-compose.yml, Makefile, pyproject.toml, .env.example
```
