from __future__ import annotations

import csv
import io
import json
import logging
import random
import time
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from datetime import date, timedelta

import requests

from taxi_pipeline.settings import SodaSettings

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

RETRYABLE_STATUS = frozenset({429, 500, 502, 503, 504})
RETRYABLE_ERRORS = (
    requests.ConnectionError,
    requests.Timeout,
    requests.exceptions.ChunkedEncodingError,
)

log = logging.getLogger(__name__)


class SodaError(RuntimeError):
    pass


class SodaSchemaError(SodaError):
    pass


class SodaClientError(SodaError):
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
    @classmethod
    def from_settings(cls, settings: SodaSettings) -> SodaClient:
        return cls(
            settings.base_url,
            app_token=settings.app_token or None,
            page_size=settings.page_size,
            timeout_seconds=settings.timeout_seconds,
            count_timeout_seconds=settings.count_timeout_seconds,
            max_attempts=settings.max_attempts,
        )

    def __init__(
        self,
        base_url: str,
        *,
        app_token: str | None = None,
        page_size: int = 50_000,
        timeout_seconds: float = 120.0,
        count_timeout_seconds: float = 60.0,
        max_attempts: int = 5,
        backoff_seconds: float = 2.0,
        max_backoff_seconds: float = 60.0,
        session: requests.Session | None = None,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        if page_size <= 0:
            raise ValueError("page_size must be positive")
        if max_attempts <= 0:
            raise ValueError("max_attempts must be positive")
        self._base_url = base_url.rstrip("/")
        self._page_size = page_size
        self._timeout = timeout_seconds
        self._count_timeout = count_timeout_seconds
        self._max_attempts = max_attempts
        self._backoff = backoff_seconds
        self._max_backoff = max_backoff_seconds
        self._sleep = sleep
        self._session = session or requests.Session()
        if app_token:
            self._session.headers["X-App-Token"] = app_token

    @property
    def base_url(self) -> str:
        return self._base_url

    def count_day(self, day: date) -> int:
        params = {"$select": "count(*) AS n", "$where": day_filter(day)}
        text = self._get("json", params, self._count_timeout)
        try:
            return int(json.loads(text)[0]["n"])
        except (ValueError, KeyError, IndexError, TypeError) as exc:
            raise SodaError(f"unexpected count(*) response: {text[:200]}") from exc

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
            text = self._get("csv", params, self._timeout)
            rows = count_csv_rows(text)
            yield Page(day=day, index=index, rows=rows, text=text)
            if rows < self._page_size:
                return
            index += 1

    def _get(self, fmt: str, params: dict[str, str], timeout: float) -> str:
        url = f"{self._base_url}.{fmt}"
        for attempt in range(1, self._max_attempts + 1):
            last = attempt == self._max_attempts
            try:
                response = self._session.get(url, params=params, timeout=timeout)
            except RETRYABLE_ERRORS as exc:
                if last:
                    raise SodaError(
                        f"SODA unreachable after {attempt} attempts: {str(exc)[:200]}"
                    ) from exc
                self._wait(attempt, None, f"{type(exc).__name__}: {str(exc)[:200]}")
                continue
            if response.status_code == 200:
                response.encoding = "utf-8"
                return response.text
            if response.status_code in RETRYABLE_STATUS and not last:
                self._wait(
                    attempt, response.headers.get("Retry-After"), f"HTTP {response.status_code}"
                )
                continue
            error = SodaError if response.status_code in RETRYABLE_STATUS else SodaClientError
            raise error(
                f"SODA returned HTTP {response.status_code} after {attempt} attempt(s): "
                f"{response.text[:200]}"
            )
        raise AssertionError("unreachable")

    def _wait(self, attempt: int, retry_after: str | None, reason: str) -> None:
        delay = self._backoff_delay(attempt, retry_after)
        log.warning(
            "SODA attempt %d/%d failed (%s), retrying in %.1fs",
            attempt,
            self._max_attempts,
            reason,
            delay,
        )
        self._sleep(delay)

    def _backoff_delay(self, attempt: int, retry_after: str | None) -> float:
        if retry_after is not None and retry_after.strip().isdigit():
            return min(float(retry_after), self._max_backoff)
        exponential = min(self._max_backoff, self._backoff * 2 ** (attempt - 1))
        return exponential * random.uniform(0.5, 1.0)
