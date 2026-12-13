# Metrics

[Français](metrics.md) · **English** · [back to the README](../README.en.md)

What every number on the dashboard and in the `bi` schema means, which trips it counts, and where it comes from. The same definitions are attached to each view and column in Postgres (`COMMENT ON`), so `\d+ bi.daily_kpis` in `make psql` shows them too.

## Scope: which trips are counted

Every metric counts **clean trips** only: silver rows that passed all reject rules and are not duplicates.

| Stage | Rule | Effect |
|---|---|---|
| Bronze | Every trip the SODA API returns for the day (`trip_start_timestamp` in `[day, day + 1)`) | Raw CSV, checked against the API's `count(*)` |
| Rejected | Missing `trip_id` or start time; a value that does not parse (timestamp, integer, decimal with more than 2 places); a start time outside its partition day; a negative amount; a duplicate `trip_id` | Row goes to `silver/taxi_trips_rejected` with its reasons and raw values |
| Clean | Everything else | Row goes to `silver/taxi_trips` with soft quality flags |

Bronze rows always equal clean plus rejected for every day. The silver task fails otherwise.

Soft flags never remove a trip. They only narrow down which trips go into an average:

| Flag | True when | Used by |
|---|---|---|
| `is_duration_valid` | `trip_seconds` is between 1 and 21,600 (6 h) | average duration |
| `is_distance_valid` | `trip_miles` is above 0 and up to 100 | average distance |
| `is_end_valid` | the end time exists and is not before the start | quality panel only |
| `is_speed_plausible` | speed ≤ 80 mph (null unless duration and distance are valid) | quality panel only |
| `is_amount_outlier` | fare or total ≥ 1,000 USD | revenue without outliers |
| `is_amount_consistent` | `trip_total` equals fare + tips + tolls + extras within 0.01 USD | quality panel only |
| `is_pickup_area_known` | pickup community area is between 1 and 77 | zone ranking |

## KPIs

| KPI | Definition | Trips included | View and column |
|---|---|---|---|
| Trips | Count of clean trips | all clean | `daily_kpis.trips` |
| Revenue | Sum of `trip_total` (USD, exact decimal) | all clean; trips without a total add 0 | `daily_kpis.revenue_usd` |
| Revenue without outliers | Revenue minus trips with a fare or total ≥ 1,000 USD | clean, not outliers | `daily_kpis.revenue_excl_outliers_usd` |
| Revenue per trip | Average `trip_total` | clean trips with a total | `daily_kpis.avg_revenue_per_trip_usd` |
| Average duration | Average `trip_seconds` / 60 | `is_duration_valid` | `daily_kpis.avg_trip_minutes` (with `duration_trips`) |
| Average distance | Average `trip_miles` | `is_distance_valid` | `daily_kpis.avg_trip_miles` (with `distance_trips`) |
| Tips to fare | Sum of tips / sum of fares | all clean | `daily_kpis.tip_to_fare_ratio` |
| Top pickup zones | Zones ranked by trips; ties share a rank | `is_pickup_area_known` | `zone_daily.pickup_rank` (per day), `top_pickup_zones` (whole period) |
| Zone share | Zone trips / all trips of the day (Unknown included in the denominator) | all clean | `zone_daily.trip_share` |
| Hourly profile | Trips per pickup hour / number of days of that type (weekday or weekend) | all clean | `hourly_profile.avg_trips_per_day` |
| Payment mix | Trips per payment type / all trips | all clean; a missing type is `Unknown` | `payment_daily.trip_share` |
| Reject rate | Rejected rows / bronze rows | bronze | `silver_quality_runs.reject_rate` |

### Averages over several days

Daily averages are not averaged again. Over a date range, an average is re-weighted by the number of trips it was computed on:

```sql
SELECT sum(avg_trip_minutes * duration_trips) / nullif(sum(duration_trips), 0) AS avg_trip_minutes
FROM bi.daily_kpis
WHERE trip_date >= '2023-01-01' AND trip_date < '2023-02-01';
```

The dashboard does exactly this. `top_pickup_zones` and `hourly_profile` do it too.

## Grain and keys

| Table (`mart`) | View (`bi`) | One row per |
|---|---|---|
| `agg_daily` | `daily_kpis` | `trip_date` |
| `agg_zone_daily` | `zone_daily` | `trip_date`, pickup community area (null for Unknown) |
| `agg_hourly` | `hourly`, `hourly_profile` | `trip_date`, `pickup_hour` |
| `agg_payment_daily` | `payment_daily` | `trip_date`, `payment_type` |
| `dim_zone` | (joined into the zone views) | community area, 1 to 77 |

The gold task checks every table against silver before publishing: per day, trips and revenue match to the cent, and no key appears twice.

## Quality gate

Between silver and gold, the `check_quality` task compares the reject rate (over the window and on the worst day) and the share of clean trips failing each flag with configurable limits. A breach fails the run before anything is published, unless the run is started with `QUALITY=warn`. The checks, Q1 2023 values and default limits are listed in [the layer details](layers.en.md#quality-gate). The result of each run is `quality_gate_status` in `bi.pipeline_runs`.

## Things to know when reading the numbers

- **Local time.** SODA timestamps are Chicago wall-clock time with no time zone. `trip_date` and `pickup_hour` are local. On the DST spring-forward day (2023-03-12) there is no 2 am hour, so that day has 23 hourly rows. On the fall-back day in November, 1 am holds two real hours, and a trip that crosses it can show an end before its start, which flags it as `is_end_valid = false`.
- **The 0.50 USD gap.** About 27% of Q1 trips have a total exactly 0.50 USD above fare + tips + tolls + extras, almost all paid by card or mobile. The dataset has no column for this charge. Revenue uses `trip_total`, so it is included; `is_amount_consistent` flags these trips.
- **Cash tips.** Tips are rarely recorded for cash trips, so `tip_to_fare_ratio` is low overall. Read it per payment type in `payment_daily`.
- **Distance zeros.** About 11% of trips report 0 miles. They count as trips and revenue but not in the average distance.
- **Zero rejects in Q1 2023.** The source is well-formed for this quarter. Quality problems show up as flags, not rejects.
- **O'Hare.** It is the second zone by trips but by far the first by revenue (about a third of the total), because airport trips are long.

## Example queries (`make psql`, or any client connected as `bi_reader`)

```sql
-- Revenue and trips per week
SELECT week_start, sum(trips) AS trips, sum(revenue_usd) AS revenue_usd
FROM bi.daily_kpis GROUP BY week_start ORDER BY week_start;

-- Top 5 pickup zones in February 2023
SELECT pickup_zone, sum(trips) AS trips
FROM bi.zone_daily
WHERE trip_date >= '2023-02-01' AND trip_date < '2023-03-01' AND pickup_community_area IS NOT NULL
GROUP BY pickup_zone ORDER BY trips DESC LIMIT 5;

-- Busiest weekday hours
SELECT pickup_hour, avg_trips_per_day FROM bi.hourly_profile
WHERE NOT is_weekend ORDER BY avg_trips_per_day DESC LIMIT 3;

-- Is the data fresh and reconciled?
SELECT * FROM bi.data_coverage;
SELECT run_id, published_at, silver_status, gold_status FROM bi.pipeline_runs ORDER BY published_at DESC;
```
