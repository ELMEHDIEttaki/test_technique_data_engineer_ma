"""Silver layer: typed, validated and deduplicated trips.

Rows that break a validation rule are not dropped silently: they are written to a
quarantine dataset with the list of rules they broke.
"""

import logging
from typing import Any

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from taxi_pipeline.processing.spark_session import build_spark_session
from taxi_pipeline.settings import (
    SILVER_QUARANTINE_PREFIX,
    SILVER_TRIPS_PREFIX,
    Settings,
    bronze_prefix,
    load_settings,
    quality_prefix,
    s3a_path,
)
from taxi_pipeline.storage import delete_prefix, get_s3_client, put_json

logger = logging.getLogger(__name__)

# Columns of the CSV returned by the SODA API, in order.
SOURCE_COLUMNS = [
    "trip_id", "taxi_id", "trip_start_timestamp", "trip_end_timestamp", "trip_seconds", "trip_miles",
    "pickup_census_tract", "dropoff_census_tract", "pickup_community_area", "dropoff_community_area",
    "fare", "tips", "tolls", "extras", "trip_total", "payment_type", "company",
    "pickup_centroid_latitude", "pickup_centroid_longitude", "pickup_centroid_location",
    "dropoff_centroid_latitude", "dropoff_centroid_longitude", "dropoff_centroid_location",
]
# Bronze is read as text: casting is done explicitly so that unparseable values are detected.
RAW_SCHEMA = StructType([StructField(name, StringType(), True) for name in SOURCE_COLUMNS])

TIMESTAMP_FORMAT = "yyyy-MM-dd'T'HH:mm:ss.SSS"
MONEY_TYPE = "decimal(12,2)"

# source column -> (silver column, type). Silver names carry their unit.
NUMERIC_COLUMNS = {
    "trip_seconds": ("trip_duration_seconds", "bigint"),
    "trip_miles": ("trip_distance_miles", "double"),
    "pickup_community_area": ("pickup_community_area", "int"),
    "dropoff_community_area": ("dropoff_community_area", "int"),
    "fare": ("fare_amount", MONEY_TYPE),
    "tips": ("tip_amount", MONEY_TYPE),
    "tolls": ("tolls_amount", MONEY_TYPE),
    "extras": ("extras_amount", MONEY_TYPE),
    "trip_total": ("total_amount", MONEY_TYPE),
    "pickup_centroid_latitude": ("pickup_latitude", "double"),
    "pickup_centroid_longitude": ("pickup_longitude", "double"),
    "dropoff_centroid_latitude": ("dropoff_latitude", "double"),
    "dropoff_centroid_longitude": ("dropoff_longitude", "double"),
}
TEXT_COLUMNS = ["trip_id", "taxi_id", "pickup_census_tract", "dropoff_census_tract", "payment_type", "company"]

# Validation thresholds (see "Règles de qualité" in the README).
MAX_TRIP_SECONDS = 24 * 3600
MAX_TRIP_MILES = 500
MAX_TOTAL_AMOUNT = 1000

SILVER_COLUMNS = [
    "trip_id", "taxi_id", "trip_start_timestamp", "trip_end_timestamp", "trip_date",
    "trip_duration_seconds", "trip_distance_miles", "pickup_community_area", "dropoff_community_area",
    "pickup_census_tract", "dropoff_census_tract",
    "fare_amount", "tip_amount", "tolls_amount", "extras_amount", "total_amount",
    "payment_type", "company",
    "pickup_latitude", "pickup_longitude", "dropoff_latitude", "dropoff_longitude",
    "_source_file", "year", "month",
]
# Columns that must never be null in Silver (guaranteed by the validation rules).
REQUIRED_SILVER_COLUMNS = [
    "trip_id", "trip_start_timestamp", "trip_end_timestamp",
    "trip_duration_seconds", "trip_distance_miles", "total_amount",
]
# Columns monitored for nulls in the Bronze input.
MONITORED_INPUT_COLUMNS = [
    "trip_id", "trip_start_timestamp", "trip_end_timestamp", "trip_duration_seconds",
    "trip_distance_miles", "total_amount", "pickup_community_area", "payment_type",
]


def read_bronze(spark: SparkSession, bronze_path: str) -> DataFrame:
    return (
        spark.read
        .schema(RAW_SCHEMA)
        .option("header", True)
        # Fail if the CSV header does not match RAW_SCHEMA (protects against column reordering).
        .option("enforceSchema", False)
        # The API escapes quotes by doubling them (RFC 4180).
        .option("escape", '"')
        .csv(f"{bronze_path}/part-*.csv")
        .withColumn("_source_file", F.col("_metadata.file_path"))
    )


def _clean(column: Column) -> Column:
    """Trim text and turn empty strings into nulls."""
    return F.nullif(F.trim(column), F.lit(""))


def _reason(condition: Column, name: str) -> Column:
    return F.when(condition, F.lit(name))


def parse_and_validate(raw: DataFrame, year: int, month: int) -> DataFrame:
    """Type the raw text columns and attach the rejection reasons of every row.

    The original values are kept in a `raw` struct for the quarantine output.
    """
    cleaned = raw.select(
        F.struct(*SOURCE_COLUMNS).alias("raw"),
        *[_clean(F.col(name)).alias(name) for name in SOURCE_COLUMNS],
        "_source_file",
    )
    typed = cleaned.select(
        "raw",
        "_source_file",
        *TEXT_COLUMNS,
        F.try_to_timestamp("trip_start_timestamp", F.lit(TIMESTAMP_FORMAT)).alias("trip_start_timestamp"),
        F.try_to_timestamp("trip_end_timestamp", F.lit(TIMESTAMP_FORMAT)).alias("trip_end_timestamp"),
        *[F.expr(f"try_cast({source} AS {data_type})").alias(target)
          for source, (target, data_type) in NUMERIC_COLUMNS.items()],
    )

    start, end = F.col("trip_start_timestamp"), F.col("trip_end_timestamp")
    duration, distance, total = F.col("trip_duration_seconds"), F.col("trip_distance_miles"), F.col("total_amount")
    amounts = [F.col(name) for name in ("fare_amount", "tip_amount", "tolls_amount", "extras_amount", "total_amount")]

    reasons = [
        _reason(F.col("trip_id").isNull(), "missing_trip_id"),
        _reason(start.isNull(), "missing_or_invalid_trip_start_timestamp"),
        _reason(end.isNull(), "missing_or_invalid_trip_end_timestamp"),
        _reason(end < start, "trip_end_before_start"),
        _reason((F.year(start) != year) | (F.month(start) != month), "outside_extraction_period"),
        *[_reason(_clean(F.col(f"raw.{source}")).isNotNull() & F.col(target).isNull(), f"unparseable_{source}")
          for source, (target, _) in NUMERIC_COLUMNS.items()],
        _reason(duration.isNull() | (duration <= 0) | (duration > MAX_TRIP_SECONDS), "invalid_trip_duration"),
        _reason(distance.isNull() | (distance < 0) | (distance > MAX_TRIP_MILES), "invalid_trip_distance"),
        _reason(total.isNull(), "missing_total_amount"),
        _reason(F.greatest(*[amount < 0 for amount in amounts]), "negative_amount"),
        _reason(total > MAX_TOTAL_AMOUNT, "total_amount_above_limit"),
    ]
    # A condition evaluating to null (e.g. comparing a null timestamp) adds no reason:
    # missing values are covered by their own rules.
    return typed.withColumn("rejection_reasons", F.array_compact(F.array(*reasons)))


def split_valid_and_rejected(flagged: DataFrame) -> tuple[DataFrame, DataFrame]:
    is_valid = F.size("rejection_reasons") == 0
    return flagged.where(is_valid), flagged.where(~is_valid)


def deduplicate_trips(trips: DataFrame) -> DataFrame:
    """Keep one row per trip_id (the business key), the first one in Bronze file order."""
    window = Window.partitionBy("trip_id").orderBy(F.col("_source_file"), F.col("trip_end_timestamp").desc())
    return trips.withColumn("_row_number", F.row_number().over(window)).where("_row_number = 1").drop("_row_number")


def to_silver(trips: DataFrame, year: int, month: int) -> DataFrame:
    return (
        trips
        .withColumn("trip_date", F.to_date("trip_start_timestamp"))
        .withColumn("year", F.lit(year))
        .withColumn("month", F.lit(month))
        .select(*SILVER_COLUMNS)
    )


def to_quarantine(rejected: DataFrame, year: int, month: int) -> DataFrame:
    return rejected.select(
        "raw.*", "rejection_reasons", "_source_file", F.lit(year).alias("year"), F.lit(month).alias("month")
    )


def null_counts(df: DataFrame, columns: list[str]) -> dict[str, int]:
    row = df.select(*[F.sum(F.col(name).isNull().cast("int")).alias(name) for name in columns]).first()
    return {name: int(row[name] or 0) for name in columns}


def rejection_reason_counts(rejected: DataFrame) -> dict[str, int]:
    rows = rejected.select(F.explode("rejection_reasons").alias("reason")).groupBy("reason").count().collect()
    return {row["reason"]: int(row["count"]) for row in sorted(rows, key=lambda r: -r["count"])}


def run_silver(year: int, month: int, settings: Settings | None = None) -> dict[str, Any]:
    settings = settings or load_settings()
    bucket = settings.datalake_bucket
    s3 = get_s3_client(settings)
    spark = build_spark_session(f"silver-{year}-{month:02d}", settings)
    try:
        raw = read_bronze(spark, s3a_path(bucket, bronze_prefix(year, month)))
        flagged = parse_and_validate(raw, year, month).cache()
        valid, rejected = split_valid_and_rejected(flagged)
        silver = to_silver(deduplicate_trips(valid), year, month).cache()

        input_rows = flagged.count()
        valid_rows = valid.count()
        output_rows = silver.count()
        rejected_rows = input_rows - valid_rows
        total_revenue = silver.agg(F.sum("total_amount")).first()[0]
        metrics = {
            "year": year,
            "month": month,
            "input_rows": input_rows,
            "rejected_rows": rejected_rows,
            "duplicate_rows": valid_rows - output_rows,
            "output_rows": output_rows,
            "rejected_ratio": round(rejected_rows / input_rows, 6) if input_rows else None,
            "rejection_reasons": rejection_reason_counts(rejected),
            "input_null_counts": null_counts(flagged, MONITORED_INPUT_COLUMNS),
            "output_null_counts": null_counts(silver, REQUIRED_SILVER_COLUMNS + ["pickup_community_area"]),
            "output_total_revenue": float(total_revenue) if total_revenue is not None else 0.0,
        }
        logger.info("Silver metrics: %s", metrics)

        # Explicitly clear the month first: with dynamic partition overwrite an empty
        # DataFrame (e.g. no rejected rows on a re-run) would leave stale files behind.
        for prefix, df in (
            (SILVER_TRIPS_PREFIX, silver),
            (SILVER_QUARANTINE_PREFIX, to_quarantine(rejected, year, month)),
        ):
            delete_prefix(s3, bucket, f"{prefix}/year={year}/month={month}/")
            df.write.mode("overwrite").partitionBy("year", "month").parquet(s3a_path(bucket, prefix))

        put_json(s3, bucket, f"{quality_prefix(year, month)}/silver_metrics.json", metrics)
        return metrics
    finally:
        spark.stop()
