import csv
from pathlib import Path

import pytest
import requests

from taxi_pipeline.ingestion.extract import download_pages, inspect_csv_page, month_bounds
from taxi_pipeline.ingestion.soda_client import PageKey, SodaClient, SodaError, build_trip_where_clause

# --- Query building ---------------------------------------------------------


def test_month_bounds():
    assert month_bounds(2025, 1) == ("2025-01-01T00:00:00", "2025-02-01T00:00:00")
    assert month_bounds(2025, 12) == ("2025-12-01T00:00:00", "2026-01-01T00:00:00")


def test_where_clause_for_first_page():
    assert build_trip_where_clause("2025-01-01T00:00:00", "2025-02-01T00:00:00") == (
        "trip_start_timestamp >= '2025-01-01T00:00:00' AND trip_start_timestamp < '2025-02-01T00:00:00'"
    )


def test_where_clause_continues_after_last_key():
    clause = build_trip_where_clause("2025-01-01T00:00:00", "2025-02-01T00:00:00",
                                     PageKey("2025-01-05T15:30:00.000", "abc"))

    assert clause.endswith(
        " AND (trip_start_timestamp > '2025-01-05T15:30:00.000' OR "
        "(trip_start_timestamp = '2025-01-05T15:30:00.000' AND trip_id > 'abc'))"
    )


def test_where_clause_escapes_quotes():
    clause = build_trip_where_clause("a", "b", PageKey("t", "it's"))

    assert "trip_id > 'it''s'" in clause


# --- CSV pages ----------------------------------------------------------------

def write_csv(path: Path, rows: list[dict], header=("trip_id", "trip_start_timestamp", "company")) -> Path:
    with path.open("w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(file, fieldnames=header, quoting=csv.QUOTE_ALL)
        writer.writeheader()
        writer.writerows(rows)
    return path


def test_inspect_csv_page_counts_rows_and_reads_last_key(tmp_path):
    path = write_csv(tmp_path / "page.csv", [
        {"trip_id": "a", "trip_start_timestamp": "2025-01-01T00:00:00.000", "company": "Taxi, Inc."},
        {"trip_id": "b", "trip_start_timestamp": "2025-01-01T00:15:00.000", "company": 'Cab "One"'},
    ])
    page = inspect_csv_page(path)

    assert page.row_count == 2
    assert page.last_key == PageKey("2025-01-01T00:15:00.000", "b")


def test_inspect_csv_page_with_header_only_or_empty_body(tmp_path):
    assert inspect_csv_page(write_csv(tmp_path / "header.csv", [])).row_count == 0
    empty = tmp_path / "empty.csv"
    empty.write_text("")
    assert inspect_csv_page(empty).row_count == 0


def test_inspect_csv_page_rejects_unexpected_header(tmp_path):
    path = write_csv(tmp_path / "bad.csv", [], header=("id", "start"))
    with pytest.raises(ValueError):
        inspect_csv_page(path)


# --- Pagination ---------------------------------------------------------------

class FakeSodaClient:
    """Serves sorted rows with the same keyset semantics as the real API query."""

    def __init__(self, rows: list[tuple[str, str]]):
        self.rows = sorted(rows)  # (trip_start_timestamp, trip_id)
        self.calls = []

    def download_trip_page(self, start, end, after, limit, destination):
        self.calls.append({"after": after, "limit": limit})
        remaining = [r for r in self.rows if after is None or r > (after.trip_start_timestamp, after.trip_id)]
        page = [{"trip_id": trip_id, "trip_start_timestamp": ts, "company": "x"} for ts, trip_id in remaining[:limit]]
        write_csv(destination, page)


# Several trips share the same timestamp, as in the source (15-minute rounding).
ROWS = [
    ("2025-01-01T00:00:00.000", "a"),
    ("2025-01-01T00:00:00.000", "b"),
    ("2025-01-01T00:00:00.000", "c"),
    ("2025-01-01T00:15:00.000", "a2"),
    ("2025-01-01T00:15:00.000", "b2"),
]


def collect_ids(pages) -> list[str]:
    ids = []
    for path, _ in pages:
        with path.open(newline="", encoding="utf-8") as file:
            ids.extend(row["trip_id"] for row in csv.DictReader(file))
    return ids


def test_pagination_returns_every_row_once_in_order(tmp_path):
    client = FakeSodaClient(ROWS)
    pages = list(download_pages(client, "s", "e", page_size=2, target_rows=5, work_dir=tmp_path))

    assert [page.row_count for _, page in pages] == [2, 2, 1]
    assert collect_ids(pages) == ["a", "b", "c", "a2", "b2"]
    assert client.calls[1]["after"] == PageKey("2025-01-01T00:00:00.000", "b")


def test_pagination_respects_max_records(tmp_path):
    client = FakeSodaClient(ROWS)
    pages = list(download_pages(client, "s", "e", page_size=2, target_rows=3, work_dir=tmp_path))

    assert [page.row_count for _, page in pages] == [2, 1]
    assert [call["limit"] for call in client.calls] == [2, 1]


def test_pagination_stops_when_source_has_fewer_rows_than_expected(tmp_path):
    client = FakeSodaClient(ROWS)
    pages = list(download_pages(client, "s", "e", page_size=2, target_rows=10, work_dir=tmp_path))

    assert sum(page.row_count for _, page in pages) == 5
    assert len(client.calls) == 3  # the short third page ends the loop


def test_pagination_stops_on_empty_page(tmp_path):
    client = FakeSodaClient(ROWS[:4])
    pages = list(download_pages(client, "s", "e", page_size=2, target_rows=10, work_dir=tmp_path))

    assert sum(page.row_count for _, page in pages) == 4
    assert len(client.calls) == 3
    assert not (tmp_path / "part-002.csv").exists()


# --- HTTP retries ---------------------------------------------------------------

class FakeResponse:
    def __init__(self, status_code=200, body=b"", json_data=None):
        self.status_code = status_code
        self.body = body
        self.json_data = json_data
        self.url = "https://example.test/resource"
        self.text = body.decode()

    def iter_content(self, chunk_size):
        for start in range(0, len(self.body), chunk_size):
            yield self.body[start:start + chunk_size]

    def json(self):
        return self.json_data

    def close(self):
        pass


class FakeSession:
    """Returns (or raises) the given outcomes in order."""

    def __init__(self, outcomes):
        self.outcomes = list(outcomes)
        self.requests = []

    def get(self, url, params=None, headers=None, timeout=None, stream=False):
        self.requests.append({"url": url, "params": params, "headers": headers})
        outcome = self.outcomes.pop(0)
        if isinstance(outcome, Exception):
            raise outcome
        return outcome


def make_client(session, max_retries=3):
    return SodaClient("https://example.test", "ajtu-isnz", app_token="token",
                      max_retries=max_retries, backoff_seconds=0, session=session)


def test_download_retries_network_errors_and_server_errors(tmp_path):
    session = FakeSession([
        requests.ConnectionError("DNS failure"),
        FakeResponse(status_code=503, body=b"busy"),
        FakeResponse(body=b'"trip_id"\n"a"\n'),
    ])
    destination = tmp_path / "page.csv"
    make_client(session).download_csv("ajtu-isnz", {"$limit": 1}, destination)

    assert destination.read_bytes() == b'"trip_id"\n"a"\n'
    assert len(session.requests) == 3
    assert session.requests[0]["headers"] == {"X-App-Token": "token"}


def test_client_errors_are_not_retried(tmp_path):
    session = FakeSession([FakeResponse(status_code=400, body=b"bad query")])

    with pytest.raises(SodaError, match="HTTP 400"):
        make_client(session).download_csv("ajtu-isnz", {}, tmp_path / "page.csv")
    assert len(session.requests) == 1


def test_gives_up_after_max_retries(tmp_path):
    session = FakeSession([requests.Timeout("slow")] * 3)

    with pytest.raises(SodaError, match="giving up after 3 attempts"):
        make_client(session, max_retries=3).download_csv("ajtu-isnz", {}, tmp_path / "page.csv")
    assert len(session.requests) == 3


def test_count_trips():
    session = FakeSession([FakeResponse(json_data=[{"row_count": "424927"}])])

    assert make_client(session).count_trips("2025-01-01T00:00:00", "2025-02-01T00:00:00") == 424927
    params = session.requests[0]["params"]
    assert params["$select"] == "count(*) AS row_count"
    assert session.requests[0]["url"] == "https://example.test/resource/ajtu-isnz.json"
