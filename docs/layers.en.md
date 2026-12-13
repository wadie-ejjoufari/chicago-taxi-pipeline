# What each layer does

[Français](layers.md) · **English** · [back to the README](../README.en.md)

## Bronze: raw, partitioned, untouched

For each day, the task:

1. queries `count(*)`;
2. downloads the CSV pages exactly as the API returns them into an `attempt=<id>` prefix, checking each page's header;
3. compares the total with `count(*)`;
4. writes `_manifest.json` last, with the keys, row counts, bytes and SHA-256 of every page, plus the source query;
5. only then deletes earlier attempts.

A day that is already present is skipped unless `force_download` is set. Even then, valid data is never deleted before its replacement is complete.

## Silver: typed, deduplicated, checked

Spark reads only the files listed in the manifests, with an explicit schema and `FAILFAST`.

- **Strict typing**: timestamps as `TIMESTAMP_NTZ` (Chicago local time); integers and amounts are validated with a regex before casting. `"7.6"` does not become `7` and `"47.004"` is not rounded: such values are rejected. Amounts are `decimal(10,2)`.
- **Rejects** go to their own table, with the list of reasons and the raw row:
  - missing id or start time;
  - unparseable value;
  - start outside the partition's day;
  - negative amount;
  - duplicate `trip_id` within the processed window. Ties are broken deterministically: the earliest attempt, then the file, then the row hash.
- **Quality flags** stay on the clean rows; they never drop them:
  - duration from 1 s to 6 h;
  - distance above 0 and up to 100 miles;
  - end present and not before the start;
  - speed at most 80 mph;
  - amount of USD 1,000 or more;
  - total consistent with its components;
  - known pickup zone.
- **Reconciliation**: for each day, bronze = clean + rejected. Otherwise the task fails, after writing its report.

## Quality gate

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

Each limit leaves clear headroom above its Q1 value: at least twice for seven of the nine checks, and 1.5 to 1.9 times for `inconsistent_amount` and `invalid_distance`, which are common in the source. The gate catches a source that degrades, not normal noise. Each one can be set with an environment variable (see [Configuration](configuration.en.md)). To explore another period without being blocked, `make run QUALITY=warn` (or the `enforce_quality_gate=false` param) logs the breaches, marks the gate `warned` and lets the run continue.

## Gold: business marts

| Table | Grain | Contents |
|---|---|---|
| `agg_daily` | day | trips, revenue (sum of `trip_total`), revenue without outliers, components, revenue per trip, average duration and distance, exclusion counts |
| `agg_zone_daily` | day × pickup zone | same metrics, rank among known zones, share of the day, an `Unknown` row |
| `agg_hourly` | day × hour | same metrics |
| `agg_payment_daily` | day × payment type | same metrics |
| `dim_zone` | zone | the 77 official community areas, from the City's dataset |

All tables share one definition of the metrics. Duration and distance averages only use trips that are valid for that measure. Before publishing, each table is checked against silver day by day: same trips, same revenue to the cent, no duplicate keys.

## Exposure

The publish step reads the window's gold data with `pyarrow`, without Spark. It then writes to PostgreSQL in **a single transaction**, under an advisory lock:

1. idempotent DDL;
2. column drift detection;
3. the `bi` views and grants are recreated;
4. `dim_zone` upsert;
5. for each mart, `DELETE` then `INSERT` of the window's days only, followed by a check of the stored rows, trips and revenue;
6. the quality reports and the run are recorded.

Any error rolls the whole thing back.
