from __future__ import annotations

import hashlib
import json
import logging
import uuid
from dataclasses import dataclass
from datetime import UTC, date, datetime

from taxi_pipeline.ingest.soda import ORDER_BY, SODA_COLUMNS, SodaClient, day_filter
from taxi_pipeline.storage import ObjectStore

BRONZE_PREFIX = "bronze/taxi_trips"
MANIFEST_NAME = "_manifest.json"
MANIFEST_VERSION = 1

log = logging.getLogger(__name__)


class BronzeIncompleteError(RuntimeError):
    pass


@dataclass(frozen=True)
class DayResult:
    trip_date: str
    status: str
    rows: int
    pages: int
    attempt_id: str


def day_prefix(day: date) -> str:
    return f"{BRONZE_PREFIX}/trip_date={day.isoformat()}"


def manifest_key(day: date) -> str:
    return f"{day_prefix(day)}/{MANIFEST_NAME}"


def read_manifest(store: ObjectStore, day: date) -> dict | None:
    key = manifest_key(day)
    if not store.exists(key):
        return None
    return json.loads(store.get_bytes(key))


def new_attempt_id(now: datetime) -> str:
    return f"{now:%Y%m%dT%H%M%SZ}-{uuid.uuid4().hex[:6]}"


def ingest_day(
    day: date,
    client: SodaClient,
    store: ObjectStore,
    *,
    force: bool = False,
    now: datetime | None = None,
) -> DayResult:
    existing = read_manifest(store, day)
    if existing is not None and not force:
        log.info("bronze %s already ingested (attempt %s), skipped", day, existing["attempt_id"])
        return DayResult(
            trip_date=day.isoformat(),
            status="skipped",
            rows=existing["rows"],
            pages=len(existing["pages"]),
            attempt_id=existing["attempt_id"],
        )

    now = now or datetime.now(UTC)
    attempt_id = new_attempt_id(now)
    attempt_prefix = f"{day_prefix(day)}/attempt={attempt_id}"

    expected_rows = client.count_day(day)
    pages = []
    for page in client.iter_day_pages(day):
        data = page.text.encode("utf-8")
        key = f"{attempt_prefix}/page-{page.index:05d}.csv"
        store.put_bytes(key, data, "text/csv")
        pages.append(
            {
                "key": key,
                "rows": page.rows,
                "bytes": len(data),
                "sha256": hashlib.sha256(data).hexdigest(),
            }
        )

    rows = sum(page["rows"] for page in pages)
    if rows != expected_rows:
        raise BronzeIncompleteError(
            f"bronze {day}: downloaded {rows} rows but source count(*) is {expected_rows}; "
            "previous data left untouched"
        )

    manifest = {
        "manifest_version": MANIFEST_VERSION,
        "trip_date": day.isoformat(),
        "attempt_id": attempt_id,
        "ingested_at": now.isoformat(),
        "expected_rows": expected_rows,
        "rows": rows,
        "pages": pages,
        "columns": list(SODA_COLUMNS),
        "source": {"url": client.base_url, "where": day_filter(day), "order": ORDER_BY},
    }
    store.put_bytes(
        manifest_key(day), json.dumps(manifest, indent=2).encode("utf-8"), "application/json"
    )

    stale = [
        key
        for key in store.list_keys(f"{day_prefix(day)}/attempt=")
        if not key.startswith(f"{attempt_prefix}/")
    ]
    removed = store.delete_keys(stale)
    log.info(
        "bronze %s ingested: %d rows in %d page(s), attempt %s, %d stale object(s) removed",
        day,
        rows,
        len(pages),
        attempt_id,
        removed,
    )
    return DayResult(
        trip_date=day.isoformat(),
        status="ingested",
        rows=rows,
        pages=len(pages),
        attempt_id=attempt_id,
    )
