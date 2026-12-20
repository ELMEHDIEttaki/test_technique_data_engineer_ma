"""Data quality checks: Bronze validation before Spark, final checks on Silver and Gold.

Each check returns a list of failure messages; the entry points write a JSON report
to the `quality/` prefix of the data lake and raise DataQualityError on any failure.
"""

import calendar
import csv
import logging
from datetime import datetime, timezone
from typing import Any

from botocore.exceptions import ClientError

from taxi_pipeline.gold_sql import connect_to_gold
from taxi_pipeline.ingestion.extract import MANIFEST_NAME
from taxi_pipeline.processing.silver import REQUIRED_SILVER_COLUMNS, SOURCE_COLUMNS
from taxi_pipeline.settings import Settings, bronze_prefix, load_settings, quality_prefix
from taxi_pipeline.storage import get_s3_client, list_objects, put_json, read_json

logger = logging.getLogger(__name__)

HEADER_READ_BYTES = 16 * 1024


class DataQualityError(RuntimeError):
    pass


# --- Bronze -------------------------------------------------------------------

def missing_source_columns(header: list[str]) -> list[str]:
    return [column for column in SOURCE_COLUMNS if column not in header]


def read_csv_header(s3, bucket: str, key: str) -> list[str]:
    """Read only the first bytes of a CSV object and parse its header line."""
    body = s3.get_object(Bucket=bucket, Key=key, Range=f"bytes=0-{HEADER_READ_BYTES - 1}")["Body"].read()
    lines = body.decode("utf-8", errors="replace").splitlines()
    return next(csv.reader(lines[:1]), [])


def validate_bronze(year: int, month: int, settings: Settings | None = None) -> dict[str, Any]:
    """Check that the Bronze partition is complete and matches its manifest, before running Spark."""
    settings = settings or load_settings()
    s3 = get_s3_client(settings)
    bucket = settings.datalake_bucket
    prefix = bronze_prefix(year, month)
    manifest_key = f"{prefix}/{MANIFEST_NAME}"

    try:
        manifest = read_json(s3, bucket, manifest_key)
    except ClientError as error:
        if error.response["Error"]["Code"] in ("NoSuchKey", "404"):
            raise DataQualityError(f"No Bronze manifest at {manifest_key}: the extraction did not complete") from error
        raise

    stored = {obj["Key"]: obj["Size"] for obj in list_objects(s3, bucket, f"{prefix}/") if obj["Key"].endswith(".csv")}
    expected_keys = {part["key"] for part in manifest["parts"]}
    failures = []

    if set(stored) != expected_keys:
        failures.append(
            f"CSV files do not match the manifest: unexpected {sorted(set(stored) - expected_keys)}, "
            f"missing {sorted(expected_keys - set(stored))}"
        )
    for part in manifest["parts"]:
        key = part["key"]
        if key not in stored:
            continue
        if stored[key] != part["bytes"]:
            failures.append(f"{key}: {stored[key]} bytes in storage, {part['bytes']} in the manifest")
        missing = missing_source_columns(read_csv_header(s3, bucket, key))
        if missing:
            failures.append(f"{key}: missing columns {missing}")

    manifest_rows = sum(part["rows"] for part in manifest["parts"])
    if manifest_rows == 0 or manifest_rows != manifest["extracted_rows"]:
        failures.append(f"Manifest rows: {manifest_rows} in parts, {manifest['extracted_rows']} extracted")

    report = {
        "year": year,
        "month": month,
        "files": len(stored),
        "rows": manifest_rows,
        "bytes": sum(stored.values()),
        "source_rows": manifest["source_rows"],
        "max_records": manifest["max_records"],
        "failures": failures,
    }
    put_json(s3, bucket, f"{quality_prefix(year, month)}/bronze_validation.json", report)
    if failures:
        raise DataQualityError("Bronze validation failed: " + "; ".join(failures))
    logger.info("Bronze validation passed: %s", report)
    return report


# --- Silver and Gold ------------------------------------------------------------

def check_silver_metrics(silver: dict[str, Any], bronze_rows: int, max_rejected_ratio: float) -> list[str]:
    failures = []
    input_rows, output_rows = silver["input_rows"], silver["output_rows"]
    rejected_rows, duplicate_rows = silver["rejected_rows"], silver["duplicate_rows"]

    if input_rows != bronze_rows:
        failures.append(f"Silver read {input_rows} rows but Bronze contains {bronze_rows}")
    if output_rows == 0:
        failures.append("Silver contains no valid trip")
    if output_rows + rejected_rows + duplicate_rows != input_rows:
        failures.append(
            f"Row counts do not add up: {output_rows} valid + {rejected_rows} rejected "
            f"+ {duplicate_rows} duplicates != {input_rows} input rows"
        )
    if input_rows and rejected_rows / input_rows > max_rejected_ratio:
        failures.append(
            f"Rejected ratio {rejected_rows / input_rows:.2%} is above the {max_rejected_ratio:.2%} threshold"
        )
    nulls = {
        column: count for column, count in silver["output_null_counts"].items()
        if column in REQUIRED_SILVER_COLUMNS and count
    }
    if nulls:
        failures.append(f"Null values in required Silver columns: {nulls}")
    return failures


def check_gold_tables(connection, year: int, month: int, silver: dict[str, Any], gold: dict[str, Any]) -> list[str]:
    """Reconcile the Gold tables (read back with DuckDB) with the Silver metrics."""
    def query(sql: str) -> tuple:
        return connection.execute(sql, [year, month]).fetchone()

    failures = []
    period = "WHERE year = ? AND month = ?"
    expected_trips = silver["output_rows"]
    expected_revenue = silver["output_total_revenue"]

    trips, revenue, days, invalid_rows = query(f"""
        SELECT sum(trip_count), sum(total_revenue), count(DISTINCT trip_date),
               count(*) FILTER (WHERE trip_count <= 0 OR total_revenue < 0)
        FROM daily_revenue {period}""")
    if trips != expected_trips:
        failures.append(f"daily_revenue: {trips} trips, Silver has {expected_trips}")
    if revenue is None or abs(float(revenue) - expected_revenue) > 0.01:
        failures.append(f"daily_revenue: total revenue {revenue}, Silver has {expected_revenue}")
    if not 1 <= (days or 0) <= calendar.monthrange(year, month)[1]:
        failures.append(f"daily_revenue: {days} distinct days for {year}-{month:02d}")
    if invalid_rows:
        failures.append(f"daily_revenue: {invalid_rows} rows with a non-positive trip count or negative revenue")

    duration_trips, invalid_rows = query(f"""
        SELECT sum(trip_count), count(*) FILTER (WHERE avg_duration_minutes <= 0 OR avg_distance_miles < 0)
        FROM daily_trip_duration {period}""")
    if duration_trips != expected_trips:
        failures.append(f"daily_trip_duration: {duration_trips} trips, Silver has {expected_trips}")
    if invalid_rows:
        failures.append(f"daily_trip_duration: {invalid_rows} rows with invalid averages")

    zone_rows, distinct_ranks, min_rank, max_rank, zone_trips = query(f"""
        SELECT count(*), count(DISTINCT pickup_rank), min(pickup_rank), max(pickup_rank), sum(trip_count)
        FROM top_pickup_zones {period}""")
    if zone_rows == 0 or not (distinct_ranks == zone_rows and min_rank == 1 and max_rank == zone_rows):
        failures.append(f"top_pickup_zones: ranks are not 1..{zone_rows} (min {min_rank}, max {max_rank})")
    expected_zone_trips = expected_trips - gold["trips_without_pickup_area"]
    if zone_trips != expected_zone_trips:
        failures.append(f"top_pickup_zones: {zone_trips} trips, expected {expected_zone_trips}")

    payment_trips, trip_share = query(f"""
        SELECT sum(trip_count), sum(trip_share_pct) FROM payment_type_summary {period}""")
    if payment_trips != expected_trips:
        failures.append(f"payment_type_summary: {payment_trips} trips, Silver has {expected_trips}")
    if trip_share is None or abs(float(trip_share) - 100) > 0.1:
        failures.append(f"payment_type_summary: trip shares add up to {trip_share}%")

    return failures


def run_final_quality_checks(
    year: int, month: int, max_rejected_ratio: float, settings: Settings | None = None
) -> dict[str, Any]:
    settings = settings or load_settings()
    s3 = get_s3_client(settings)
    bucket = settings.datalake_bucket
    prefix = quality_prefix(year, month)

    bronze = read_json(s3, bucket, f"{prefix}/bronze_validation.json")
    silver = read_json(s3, bucket, f"{prefix}/silver_metrics.json")
    gold = read_json(s3, bucket, f"{prefix}/gold_metrics.json")

    failures = check_silver_metrics(silver, bronze["rows"], max_rejected_ratio)
    connection = connect_to_gold(settings)
    try:
        failures += check_gold_tables(connection, year, month, silver, gold)
    finally:
        connection.close()

    report = {
        "year": year,
        "month": month,
        "status": "failed" if failures else "passed",
        "bronze_rows": bronze["rows"],
        "silver_rows": silver["output_rows"],
        "rejected_rows": silver["rejected_rows"],
        "duplicate_rows": silver["duplicate_rows"],
        "rejected_ratio": silver["rejected_ratio"],
        "max_rejected_ratio": max_rejected_ratio,
        "failures": failures,
        "checked_at": datetime.now(timezone.utc).isoformat(),
    }
    put_json(s3, bucket, f"{prefix}/quality_report.json", report)
    if failures:
        raise DataQualityError("Data quality checks failed:\n- " + "\n- ".join(failures))
    logger.info("Data quality checks passed: %s", report)
    return report
