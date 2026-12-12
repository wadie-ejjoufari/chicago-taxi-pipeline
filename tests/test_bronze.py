import hashlib
import json
from datetime import UTC, date, datetime

import pytest

from fakes import make_csv
from taxi_pipeline.ingest.bronze import (
    BronzeIncompleteError,
    day_prefix,
    ingest_day,
    manifest_key,
)
from taxi_pipeline.ingest.soda import Page, SodaError

DAY = date(2023, 1, 2)
NOW = datetime(2026, 12, 12, 20, 0, tzinfo=UTC)


class FakeClient:
    base_url = "http://soda/res"

    def __init__(self, page_rows, *, count=None, fail_after_page=None):
        self.page_rows = list(page_rows)
        self.count = sum(self.page_rows) if count is None else count
        self.fail_after_page = fail_after_page
        self.downloads = 0

    def count_day(self, day):
        return self.count

    def iter_day_pages(self, day):
        self.downloads += 1
        start = 0
        for index, rows in enumerate(self.page_rows):
            yield Page(day=day, index=index, rows=rows, text=make_csv(rows, start=start))
            start += rows
            if self.fail_after_page == index:
                raise SodaError("simulated outage")


def manifest(store):
    return json.loads(store.get_bytes(manifest_key(DAY)))


def attempts(store):
    return {key.split("/")[3] for key in store.list_keys(f"{day_prefix(DAY)}/attempt=")}


def test_first_ingest_writes_pages_then_manifest(store):
    result = ingest_day(DAY, FakeClient([4, 4, 1]), store, now=NOW)

    assert result.status == "ingested"
    assert (result.rows, result.pages) == (9, 3)
    m = manifest(store)
    assert m["rows"] == m["expected_rows"] == 9
    assert m["trip_date"] == "2023-01-02"
    assert m["source"]["where"].startswith("trip_start_timestamp >= '2023-01-02")
    assert [p["rows"] for p in m["pages"]] == [4, 4, 1]
    for page in m["pages"]:
        assert page["key"].startswith(f"{day_prefix(DAY)}/attempt={m['attempt_id']}/page-")
        assert hashlib.sha256(store.get_bytes(page["key"])).hexdigest() == page["sha256"]


def test_existing_manifest_is_skipped_without_download(store):
    ingest_day(DAY, FakeClient([3]), store, now=NOW)
    client = FakeClient([3])

    result = ingest_day(DAY, client, store, now=NOW)

    assert result.status == "skipped"
    assert result.rows == 3
    assert client.downloads == 0


def test_force_replaces_attempt_and_removes_the_old_one(store):
    ingest_day(DAY, FakeClient([3]), store, now=NOW)
    old = manifest(store)["attempt_id"]

    ingest_day(DAY, FakeClient([3]), store, force=True, now=NOW)

    new = manifest(store)["attempt_id"]
    assert new != old
    assert attempts(store) == {f"attempt={new}"}


def test_count_mismatch_keeps_previous_data(store):
    ingest_day(DAY, FakeClient([3]), store, now=NOW)
    before = manifest(store)

    with pytest.raises(BronzeIncompleteError, match="count"):
        ingest_day(DAY, FakeClient([3], count=5), store, force=True, now=NOW)

    assert manifest(store) == before
    assert all(store.exists(p["key"]) for p in before["pages"])


def test_outage_mid_download_keeps_previous_data_and_next_run_cleans_up(store):
    ingest_day(DAY, FakeClient([2]), store, now=NOW)
    before = manifest(store)

    with pytest.raises(SodaError):
        ingest_day(DAY, FakeClient([2, 2, 1], fail_after_page=0), store, force=True, now=NOW)

    assert manifest(store) == before
    assert len(attempts(store)) == 2

    ingest_day(DAY, FakeClient([2]), store, force=True, now=NOW)
    assert attempts(store) == {f"attempt={manifest(store)['attempt_id']}"}


def test_empty_day_is_recorded(store):
    result = ingest_day(DAY, FakeClient([0]), store, now=NOW)

    assert (result.status, result.rows) == ("ingested", 0)
    assert manifest(store)["expected_rows"] == 0
