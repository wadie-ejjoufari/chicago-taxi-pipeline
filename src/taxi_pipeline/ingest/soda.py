from __future__ import annotations

import csv
import io
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import date, timedelta

import requests

SODA_COLUMNS: tuple[str, ...] = (
    "trip_id",
    "taxi_id",
    "trip_start_timestamp",
    "trip_end_timestamp",
    "trip_seconds",
    "trip_miles",
    "pickup_census_tract",
    "dropoff_census_tract",
    "pickup_community_area",
    "dropoff_community_area",
    "fare",
    "tips",
    "tolls",
    "extras",
    "trip_total",
    "payment_type",
    "company",
    "pickup_centroid_latitude",
    "pickup_centroid_longitude",
    "pickup_centroid_location",
    "dropoff_centroid_latitude",
    "dropoff_centroid_longitude",
    "dropoff_centroid_location",
)

ORDER_BY = "trip_start_timestamp,trip_id"


class SodaError(RuntimeError):
    pass


class SodaSchemaError(SodaError):
    pass


@dataclass(frozen=True)
class Page:
    day: date
    index: int
    rows: int
    text: str


def day_filter(day: date) -> str:
    start = day.isoformat()
    end = (day + timedelta(days=1)).isoformat()
    return f"trip_start_timestamp >= '{start}T00:00:00' AND trip_start_timestamp < '{end}T00:00:00'"


def count_csv_rows(text: str, expected_header: tuple[str, ...] = SODA_COLUMNS) -> int:
    reader = csv.reader(io.StringIO(text, newline=""))
    header = next(reader, None)
    if header is None:
        raise SodaSchemaError("empty response, expected at least a CSV header")
    if tuple(header) != expected_header:
        raise SodaSchemaError(f"unexpected CSV header: {header}")
    return sum(1 for _ in reader)


class SodaClient:
    def __init__(
        self,
        base_url: str,
        *,
        app_token: str | None = None,
        page_size: int = 50_000,
        timeout_seconds: float = 120.0,
        session: requests.Session | None = None,
    ) -> None:
        if page_size <= 0:
            raise ValueError("page_size must be positive")
        self._base_url = base_url.rstrip("/")
        self._page_size = page_size
        self._timeout = timeout_seconds
        self._session = session or requests.Session()
        if app_token:
            self._session.headers["X-App-Token"] = app_token

    def iter_day_pages(self, day: date) -> Iterator[Page]:
        index = 0
        while True:
            params = {
                "$select": ",".join(SODA_COLUMNS),
                "$where": day_filter(day),
                "$order": ORDER_BY,
                "$limit": str(self._page_size),
                "$offset": str(index * self._page_size),
            }
            text = self._get_csv(params)
            rows = count_csv_rows(text)
            yield Page(day=day, index=index, rows=rows, text=text)
            if rows < self._page_size:
                return
            index += 1

    def _get_csv(self, params: dict[str, str]) -> str:
        response = self._session.get(f"{self._base_url}.csv", params=params, timeout=self._timeout)
        if response.status_code != 200:
            raise SodaError(f"SODA returned HTTP {response.status_code}: {response.text[:200]}")
        response.encoding = "utf-8"
        return response.text
