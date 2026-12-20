"""Extract one month of Chicago taxi trips from the SODA API into the Bronze layer.

Usage (inside the scheduler container):
    python -m taxi_pipeline.ingestion.extract --year 2025 --month 1 [--max-records 100000]
"""

import argparse
import csv
import logging
import tempfile
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any

from taxi_pipeline.ingestion.soda_client import TRIP_SORT_ORDER, PageKey, SodaClient, build_trip_where_clause
from taxi_pipeline.settings import COMMUNITY_AREAS_KEY, Settings, bronze_prefix, load_settings
from taxi_pipeline.storage import delete_prefix, ensure_bucket, get_s3_client, put_json

logger = logging.getLogger(__name__)

MANIFEST_NAME = "_manifest.json"
# "Boundaries - Community Areas": maps the community area numbers used in the trips to names.
COMMUNITY_AREAS_DATASET_ID = "igwz-8jzy"


@dataclass(frozen=True)
class CsvPage:
    row_count: int
    header: list[str]
    last_key: PageKey | None


def month_bounds(year: int, month: int) -> tuple[str, str]:
    """Return [start, end) of a calendar month as SoQL floating timestamps."""
    start = date(year, month, 1)
    end = date(year + 1, 1, 1) if month == 12 else date(year, month + 1, 1)
    return f"{start.isoformat()}T00:00:00", f"{end.isoformat()}T00:00:00"


def inspect_csv_page(path: Path) -> CsvPage:
    """Count the data rows of a downloaded page and read the sort key of its last row."""
    with path.open(newline="", encoding="utf-8") as file:
        reader = csv.reader(file)
        header = next(reader, [])
        if not header:
            return CsvPage(row_count=0, header=[], last_key=None)
        if "trip_start_timestamp" not in header or "trip_id" not in header:
            raise ValueError(f"{path.name}: unexpected CSV header {header}")
        timestamp_index = header.index("trip_start_timestamp")
        trip_id_index = header.index("trip_id")

        row_count = 0
        last_row = None
        for row in reader:
            row_count += 1
            last_row = row

    last_key = PageKey(last_row[timestamp_index], last_row[trip_id_index]) if last_row else None
    return CsvPage(row_count=row_count, header=header, last_key=last_key)


def download_pages(
    client: SodaClient, start: str, end: str, page_size: int, target_rows: int, work_dir: Path
) -> Iterator[tuple[Path, CsvPage]]:
    """Download pages in (trip_start_timestamp, trip_id) order into work_dir.

    Stops when target_rows have been downloaded or when the API returns a page
    shorter than requested (no more rows).
    """
    downloaded = 0
    after: PageKey | None = None
    page_number = 0
    while downloaded < target_rows:
        limit = min(page_size, target_rows - downloaded)
        path = work_dir / f"part-{page_number:03d}.csv"
        client.download_trip_page(start, end, after, limit, path)
        page = inspect_csv_page(path)
        if page.row_count == 0:
            path.unlink()
            return

        yield path, page
        downloaded += page.row_count
        after = page.last_key
        page_number += 1
        if page.row_count < limit:
            return


def build_soda_client(settings: Settings) -> SodaClient:
    return SodaClient(
        base_url=settings.soda_base_url,
        dataset_id=settings.soda_dataset_id,
        app_token=settings.soda_app_token,
        timeout_seconds=settings.soda_timeout_seconds,
        max_retries=settings.soda_max_retries,
    )


def extract_month_to_bronze(
    year: int,
    month: int,
    max_records: int | None = None,
    page_size: int | None = None,
    settings: Settings | None = None,
) -> dict[str, Any]:
    """Replace the Bronze partition of a month with a fresh extraction from the API.

    The manifest is written last: its presence means the extraction is complete.
    """
    settings = settings or load_settings()
    page_size = page_size or settings.soda_page_size
    bucket = settings.datalake_bucket
    start, end = month_bounds(year, month)
    client = build_soda_client(settings)
    s3 = get_s3_client(settings)
    ensure_bucket(s3, bucket)

    source_rows = client.count_trips(start, end)
    target_rows = source_rows if max_records is None else min(source_rows, max_records)
    logger.info(
        "Dataset %s has %d trips in [%s, %s); extracting %d rows with pages of %d",
        settings.soda_dataset_id, source_rows, start, end, target_rows, page_size,
    )
    if target_rows == 0:
        raise RuntimeError(f"No trips found in [{start}, {end}) for dataset {settings.soda_dataset_id}")

    prefix = bronze_prefix(year, month)
    removed = delete_prefix(s3, bucket, f"{prefix}/")
    if removed:
        logger.info("Removed %d objects of a previous extraction under %s", removed, prefix)

    parts: list[dict[str, Any]] = []
    columns: list[str] = []
    with tempfile.TemporaryDirectory(prefix="soda-") as tmp:
        for path, page in download_pages(client, start, end, page_size, target_rows, Path(tmp)):
            key = f"{prefix}/{path.name}"
            size = path.stat().st_size
            s3.upload_file(str(path), bucket, key)
            path.unlink()
            columns = columns or page.header
            parts.append({"key": key, "rows": page.row_count, "bytes": size})
            logger.info(
                "Uploaded %s: %d rows (%d / %d)",
                key, page.row_count, sum(part["rows"] for part in parts), target_rows,
            )

    extracted_rows = sum(part["rows"] for part in parts)
    if extracted_rows != target_rows:
        raise RuntimeError(
            f"Extracted {extracted_rows} rows but expected {target_rows}. The source may have "
            "changed during the extraction or a response was truncated. No manifest written."
        )

    manifest = {
        "source": "Chicago Data Portal - SODA API",
        "dataset_id": settings.soda_dataset_id,
        "resource_url": client.resource_url(settings.soda_dataset_id, "csv"),
        "where": build_trip_where_clause(start, end),
        "order": TRIP_SORT_ORDER,
        "period_start": start,
        "period_end": end,
        "page_size": page_size,
        "max_records": max_records,
        "source_rows": source_rows,
        "extracted_rows": extracted_rows,
        "columns": columns,
        "parts": parts,
        "extracted_at": datetime.now(timezone.utc).isoformat(),
    }
    put_json(s3, bucket, f"{prefix}/{MANIFEST_NAME}", manifest)
    logger.info("Bronze extraction complete: %d rows in %d files under %s", extracted_rows, len(parts), prefix)

    community_area_rows = extract_community_areas(client, s3, bucket)
    return {
        "bronze_prefix": prefix,
        "source_rows": source_rows,
        "extracted_rows": extracted_rows,
        "files": len(parts),
        "community_areas": community_area_rows,
    }


def extract_community_areas(client: SodaClient, s3, bucket: str) -> int:
    """Store the community area reference table (77 rows) in Bronze, unchanged."""
    params = {"$select": "area_numbe,community", "$order": "area_numbe", "$limit": 1000}
    with tempfile.TemporaryDirectory(prefix="soda-") as tmp:
        path = Path(tmp) / "community_areas.csv"
        client.download_csv(COMMUNITY_AREAS_DATASET_ID, params, path)
        with path.open(newline="", encoding="utf-8") as file:
            row_count = max(sum(1 for _ in csv.reader(file)) - 1, 0)
        if row_count == 0:
            raise RuntimeError(f"Community areas dataset {COMMUNITY_AREAS_DATASET_ID} returned no rows")
        s3.upload_file(str(path), bucket, COMMUNITY_AREAS_KEY)
    logger.info("Stored %d community areas at %s", row_count, COMMUNITY_AREAS_KEY)
    return row_count


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--year", type=int, required=True)
    parser.add_argument("--month", type=int, required=True, choices=range(1, 13), metavar="MONTH")
    parser.add_argument("--max-records", type=int, default=None)
    parser.add_argument("--page-size", type=int, default=None)
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s - %(message)s")
    summary = extract_month_to_bronze(args.year, args.month, args.max_records, args.page_size)
    logger.info("Summary: %s", summary)


if __name__ == "__main__":
    main()
