from datetime import date

import pytest
import requests

from fakes import FakeResponse, FakeSession, make_csv
from taxi_pipeline.ingest.soda import (
    SODA_COLUMNS,
    SodaClient,
    SodaClientError,
    SodaError,
    SodaSchemaError,
    count_csv_rows,
    day_filter,
)
from taxi_pipeline.settings import Settings

DAY = date(2023, 1, 2)


def client(script, **kwargs) -> tuple[SodaClient, FakeSession, list[float]]:
    session = FakeSession(script)
    sleeps: list[float] = []
    kwargs.setdefault("max_attempts", 4)
    return (
        SodaClient("http://soda/res", session=session, sleep=sleeps.append, **kwargs),
        session,
        sleeps,
    )


def test_day_filter_is_half_open():
    assert day_filter(DAY) == (
        "trip_start_timestamp >= '2023-01-02T00:00:00' "
        "AND trip_start_timestamp < '2023-01-03T00:00:00'"
    )


def test_day_filter_crosses_month_and_year():
    assert "< '2024-01-01T00:00:00'" in day_filter(date(2023, 12, 31))


def test_count_csv_rows_counts_quoted_newlines_as_one_row():
    header = ",".join(f'"{c}"' for c in SODA_COLUMNS)
    body = '"a\nb"' + "," * (len(SODA_COLUMNS) - 1)
    assert count_csv_rows(f"{header}\n{body}\n") == 1


@pytest.mark.parametrize("text", ["", '"trip_id","taxi_id"\n'])
def test_count_csv_rows_rejects_missing_or_unexpected_header(text):
    with pytest.raises(SodaSchemaError):
        count_csv_rows(text)


def test_pages_until_a_short_page():
    soda, session, _ = client(
        [
            FakeResponse(text=make_csv(2)),
            FakeResponse(text=make_csv(2)),
            FakeResponse(text=make_csv(1)),
        ],
        page_size=2,
    )

    pages = list(soda.iter_day_pages(DAY))

    assert [p.rows for p in pages] == [2, 2, 1]
    assert [p.index for p in pages] == [0, 1, 2]
    assert [c["params"]["$offset"] for c in session.calls] == ["0", "2", "4"]


def test_every_request_is_filtered_ordered_and_selects_fixed_columns():
    soda, session, _ = client([FakeResponse(text=make_csv(0))])

    list(soda.iter_day_pages(DAY))

    params = session.calls[0]["params"]
    assert session.calls[0]["url"] == "http://soda/res.csv"
    assert params["$where"] == day_filter(DAY)
    assert params["$order"] == "trip_start_timestamp,trip_id"
    assert params["$select"] == ",".join(SODA_COLUMNS)


def test_app_token_is_sent_as_header():
    soda, session, _ = client([], app_token="token-123")

    assert session.headers["X-App-Token"] == "token-123"


def test_retries_honour_retry_after():
    soda, session, sleeps = client(
        [FakeResponse(429, headers={"Retry-After": "7"}), FakeResponse(text=make_csv(1))]
    )

    assert [p.rows for p in soda.iter_day_pages(DAY)] == [1]
    assert sleeps == [7.0]


def test_retry_after_is_capped():
    soda, _, sleeps = client(
        [FakeResponse(503, headers={"Retry-After": "3600"}), FakeResponse(text=make_csv(1))],
        max_backoff_seconds=60,
    )

    list(soda.iter_day_pages(DAY))

    assert sleeps == [60.0]


@pytest.mark.parametrize(
    "failure",
    [
        FakeResponse(500),
        FakeResponse(502),
        FakeResponse(503),
        FakeResponse(504),
        requests.ConnectionError("reset"),
        requests.Timeout("read timed out"),
        requests.exceptions.ChunkedEncodingError("IncompleteRead"),
    ],
)
def test_transient_failures_are_retried(failure):
    soda, session, sleeps = client([failure, FakeResponse(text=make_csv(3))])

    assert [p.rows for p in soda.iter_day_pages(DAY)] == [3]
    assert len(session.calls) == 2
    assert len(sleeps) == 1


def test_backoff_grows_and_stays_within_jitter_bounds():
    soda, _, sleeps = client([FakeResponse(500)] * 3 + [FakeResponse(text=make_csv(0))])

    list(soda.iter_day_pages(DAY))

    for attempt, delay in enumerate(sleeps, start=1):
        base = 2.0 * 2 ** (attempt - 1)
        assert base * 0.5 <= delay <= base


def test_gives_up_after_max_attempts():
    soda, session, _ = client([requests.Timeout("slow")] * 4)

    with pytest.raises(SodaError, match="after 4 attempts"):
        list(soda.iter_day_pages(DAY))
    assert len(session.calls) == 4


@pytest.mark.parametrize("status", [400, 401, 403, 404])
def test_client_errors_are_not_retried(status):
    soda, session, sleeps = client([FakeResponse(status, text="nope")])

    with pytest.raises(SodaClientError, match=f"HTTP {status}"):
        list(soda.iter_day_pages(DAY))
    assert len(session.calls) == 1
    assert sleeps == []


def test_exhausted_retries_on_a_server_error_stay_retryable_for_airflow():
    soda, _, _ = client([FakeResponse(503)] * 4)

    with pytest.raises(SodaError, match="HTTP 503") as raised:
        list(soda.iter_day_pages(DAY))
    assert not isinstance(raised.value, SodaClientError)


def test_count_day_uses_same_filter_and_json_endpoint():
    soda, session, _ = client([FakeResponse(text='[{"n":"9522"}]')], count_timeout_seconds=12)

    assert soda.count_day(DAY) == 9522
    assert session.calls[0]["url"] == "http://soda/res.json"
    assert session.calls[0]["params"] == {"$select": "count(*) AS n", "$where": day_filter(DAY)}
    assert session.calls[0]["timeout"] == 12


@pytest.mark.parametrize("body", ["<html>oops</html>", "[]", '[{"x":"1"}]', '[{"n":"many"}]'])
def test_count_day_rejects_unexpected_body(body):
    soda, _, _ = client([FakeResponse(text=body)])

    with pytest.raises(SodaError, match="unexpected count"):
        soda.count_day(DAY)


def test_from_settings_maps_every_field():
    settings = Settings.from_env(
        {
            "SODA_BASE_URL": "https://soda.example/res",
            "SODA_PAGE_SIZE": "1000",
            "SODA_APP_TOKEN": "t",
        }
    ).soda
    soda = SodaClient.from_settings(settings)

    assert soda.base_url == "https://soda.example/res"
    assert soda._page_size == 1000
    assert soda._session.headers["X-App-Token"] == "t"
