from __future__ import annotations

import csv
import io
import json
from collections.abc import Iterable, Iterator
from datetime import date
from pathlib import Path

from taxi_pipeline.ingest.bronze import day_prefix, manifest_key
from taxi_pipeline.ingest.soda import SODA_COLUMNS

ATTEMPT = "20261212T100000Z-abc123"
PUBLISHED_DAYS = (date(2023, 1, 2), date(2023, 1, 3))

VALID_TRIP = {
    "trip_start_timestamp": "2023-01-02T10:00:00.000",
    "trip_end_timestamp": "2023-01-02T10:30:00.000",
    "trip_seconds": "1800",
    "trip_miles": "10",
    "pickup_community_area": "8",
    "dropoff_community_area": "32",
    "fare": "20.00",
    "tips": "4.00",
    "tolls": "0",
    "extras": "1.00",
    "trip_total": "25.00",
    "payment_type": "Credit Card",
    "company": "Flash Cab",
}


def trip_row(trip_id: str = "trip-1", **overrides: str) -> dict[str, str]:
    row = dict.fromkeys(SODA_COLUMNS, "")
    row.update(VALID_TRIP, trip_id=trip_id)
    row.update(overrides)
    return row


def rows_csv(rows: Iterable[dict[str, str]]) -> str:
    out = io.StringIO()
    writer = csv.DictWriter(
        out, fieldnames=SODA_COLUMNS, quoting=csv.QUOTE_ALL, lineterminator="\n"
    )
    writer.writeheader()
    writer.writerows(rows)
    return out.getvalue()


def make_csv(rows: int, *, header: Iterable[str] = SODA_COLUMNS, start: int = 0) -> str:
    out = io.StringIO()
    writer = csv.writer(out, quoting=csv.QUOTE_ALL, lineterminator="\n")
    columns = list(header)
    writer.writerow(columns)
    for i in range(start, start + rows):
        writer.writerow([f"trip-{i:06d}"] + [""] * (len(columns) - 1))
    return out.getvalue()


class FakeResponse:
    def __init__(self, status_code: int = 200, text: str = "", headers: dict | None = None):
        self.status_code = status_code
        self.text = text
        self.headers = headers or {}
        self.encoding = None


class FakeSession:
    def __init__(self, script: Iterable[FakeResponse | Exception]):
        self.script = list(script)
        self.calls: list[dict] = []
        self.headers: dict[str, str] = {}

    def get(self, url: str, params: dict, timeout: float) -> FakeResponse:
        self.calls.append({"url": url, "params": dict(params), "timeout": timeout})
        item = self.script.pop(0)
        if isinstance(item, Exception):
            raise item
        return item


class InMemoryStore:
    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}

    def put_bytes(self, key: str, data: bytes, content_type: str = "") -> None:
        self.objects[key] = data

    def get_bytes(self, key: str) -> bytes:
        return self.objects[key]

    def exists(self, key: str) -> bool:
        return key in self.objects

    def list_keys(self, prefix: str) -> Iterator[str]:
        yield from sorted(k for k in self.objects if k.startswith(prefix))

    def delete_keys(self, keys: Iterable[str]) -> int:
        keys = list(keys)
        for key in keys:
            del self.objects[key]
        return len(keys)


class LocalStore:
    def __init__(self, root: Path) -> None:
        self.root = root

    def put_bytes(self, key: str, data: bytes, content_type: str = "") -> None:
        path = self.root / key
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)

    def get_bytes(self, key: str) -> bytes:
        return (self.root / key).read_bytes()

    def exists(self, key: str) -> bool:
        return (self.root / key).is_file()

    def list_keys(self, prefix: str) -> Iterator[str]:
        for path in sorted(self.root.rglob("*")):
            key = path.relative_to(self.root).as_posix()
            if path.is_file() and key.startswith(prefix):
                yield key

    def delete_keys(self, keys: Iterable[str]) -> int:
        keys = list(keys)
        for key in keys:
            (self.root / key).unlink()
        return len(keys)


def trips_on(day, count, prefix="t", **overrides):
    start = f"{day.isoformat()}T10:00:00.000"
    return [
        trip_row(f"{prefix}{day:%m%d}-{i}", trip_start_timestamp=start, **overrides)
        for i in range(count)
    ]


def seed_bronze(store, day, pages, *, attempt=ATTEMPT, manifest_rows=None):
    entries = []
    for index, rows in enumerate(pages):
        key = f"{day_prefix(day)}/attempt={attempt}/page-{index:05d}.csv"
        store.put_bytes(key, rows_csv(rows).encode())
        entries.append({"key": key, "rows": len(rows)})
    rows = sum(entry["rows"] for entry in entries)
    manifest = {
        "trip_date": day.isoformat(),
        "attempt_id": attempt,
        "rows": rows if manifest_rows is None else manifest_rows,
        "pages": entries,
    }
    store.put_bytes(manifest_key(day), json.dumps(manifest).encode())
