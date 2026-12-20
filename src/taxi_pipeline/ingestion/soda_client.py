"""Minimal client for the Socrata SODA API of the Chicago Data Portal."""

import logging
import time
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any, TypeVar

import requests

logger = logging.getLogger(__name__)

RETRYABLE_STATUS_CODES = {429, 500, 502, 503, 504}
# (trip_start_timestamp, trip_id) is unique: trip_id is the primary key of the dataset.
TRIP_SORT_ORDER = "trip_start_timestamp,trip_id"
DOWNLOAD_CHUNK_BYTES = 1024 * 1024

T = TypeVar("T")


class SodaError(RuntimeError):
    """Non-recoverable API error, or retries exhausted."""


class _RetryableError(Exception):
    pass


@dataclass(frozen=True)
class PageKey:
    """Sort key of the last row of a page, used to request the next page."""

    trip_start_timestamp: str
    trip_id: str


def _quote(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def build_trip_where_clause(start: str, end: str, after: PageKey | None = None) -> str:
    """SoQL filter for trips starting in [start, end), strictly after `after` in sort order.

    Keyset pagination: instead of $offset (slower for deep pages and unstable if rows
    are inserted), each page starts right after the last (timestamp, trip_id) seen.
    Timestamps are rounded to 15 minutes in the source, so trip_id breaks the ties.
    """
    clause = f"trip_start_timestamp >= {_quote(start)} AND trip_start_timestamp < {_quote(end)}"
    if after is not None:
        ts, trip_id = _quote(after.trip_start_timestamp), _quote(after.trip_id)
        clause += f" AND (trip_start_timestamp > {ts} OR (trip_start_timestamp = {ts} AND trip_id > {trip_id}))"
    return clause


class SodaClient:
    def __init__(
        self,
        base_url: str,
        dataset_id: str,
        app_token: str | None = None,
        timeout_seconds: int = 300,
        max_retries: int = 5,
        backoff_seconds: float = 5.0,
        session: requests.Session | None = None,
    ):
        self.base_url = base_url.rstrip("/")
        self.dataset_id = dataset_id
        self.timeout_seconds = timeout_seconds
        self.max_retries = max_retries
        self.backoff_seconds = backoff_seconds
        self.session = session or requests.Session()
        self.headers = {"X-App-Token": app_token} if app_token else {}

    def resource_url(self, dataset_id: str, file_format: str) -> str:
        return f"{self.base_url}/resource/{dataset_id}.{file_format}"

    def count_trips(self, start: str, end: str) -> int:
        params = {"$select": "count(*) AS row_count", "$where": build_trip_where_clause(start, end)}
        url = self.resource_url(self.dataset_id, "json")
        rows = self._with_retries("count trips", lambda: self._get_json(url, params))
        return int(rows[0]["row_count"])

    def download_trip_page(
        self, start: str, end: str, after: PageKey | None, limit: int, destination: Path
    ) -> None:
        params = {
            "$where": build_trip_where_clause(start, end, after),
            "$order": TRIP_SORT_ORDER,
            "$limit": limit,
        }
        self.download_csv(self.dataset_id, params, destination)

    def download_csv(self, dataset_id: str, params: dict[str, Any], destination: Path) -> None:
        """Stream a CSV response to a local file (never held entirely in memory)."""
        url = self.resource_url(dataset_id, "csv")
        self._with_retries(f"download {dataset_id}", lambda: self._stream_to_file(url, params, destination))

    def _send(self, url: str, params: dict[str, Any], stream: bool) -> requests.Response:
        response = self.session.get(
            url, params=params, headers=self.headers, timeout=self.timeout_seconds, stream=stream
        )
        if response.status_code == 200:
            return response
        message = f"HTTP {response.status_code} from {response.url}: {response.text[:500]}"
        response.close()
        if response.status_code in RETRYABLE_STATUS_CODES:
            raise _RetryableError(message)
        raise SodaError(message)

    def _get_json(self, url: str, params: dict[str, Any]) -> Any:
        response = self._send(url, params, stream=False)
        try:
            return response.json()
        finally:
            response.close()

    def _stream_to_file(self, url: str, params: dict[str, Any], destination: Path) -> None:
        response = self._send(url, params, stream=True)
        try:
            with destination.open("wb") as file:
                for chunk in response.iter_content(chunk_size=DOWNLOAD_CHUNK_BYTES):
                    file.write(chunk)
        finally:
            response.close()

    def _with_retries(self, description: str, operation: Callable[[], T]) -> T:
        """Retry network errors, timeouts, 429 and 5xx with exponential backoff.

        The whole operation is retried, so a download interrupted mid-stream
        restarts from scratch and overwrites the partial file.
        """
        for attempt in range(1, self.max_retries + 1):
            try:
                return operation()
            except (
                _RetryableError,
                requests.ConnectionError,
                requests.Timeout,
                requests.exceptions.ChunkedEncodingError,
            ) as error:
                if attempt == self.max_retries:
                    raise SodaError(f"{description}: giving up after {attempt} attempts ({error})") from error
                delay = self.backoff_seconds * 2 ** (attempt - 1)
                logger.warning(
                    "%s failed (attempt %d/%d): %s. Retrying in %.0fs",
                    description, attempt, self.max_retries, error, delay,
                )
                time.sleep(delay)
        raise AssertionError("unreachable")
