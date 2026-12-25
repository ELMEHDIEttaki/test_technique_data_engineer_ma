import pytest
from pyspark.sql.types import StringType, StructField, StructType

from taxi_pipeline.processing.silver import (
    RAW_SCHEMA,
    SOURCE_COLUMNS,
    deduplicate_trips,
    parse_and_validate,
    split_valid_and_rejected,
    to_silver,
)
from taxi_pipeline.processing.spark_session import base_builder

# A valid trip as returned by the API (every value is text).
VALID_TRIP = {
    "trip_id": "trip-001",
    "taxi_id": "taxi-a",
    "trip_start_timestamp": "2025-01-10T08:00:00.000",
    "trip_end_timestamp": "2025-01-10T08:15:00.000",
    "trip_seconds": "900",
    "trip_miles": "3.5",
    "pickup_census_tract": None,
    "dropoff_census_tract": "17031320100",
    "pickup_community_area": "8",
    "dropoff_community_area": "32",
    "fare": "12.25",
    "tips": "2.00",
    "tolls": "0",
    "extras": "1",
    "trip_total": "15.25",
    "payment_type": "Credit Card",
    "company": "Flash Cab",
    "pickup_centroid_latitude": "41.899602111",
    "pickup_centroid_longitude": "-87.633308037",
    "pickup_centroid_location": "POINT (-87.6333080367 41.899602111)",
    "dropoff_centroid_latitude": "41.884987192",
    "dropoff_centroid_longitude": "-87.620992913",
    "dropoff_centroid_location": "POINT (-87.6209929134 41.8849871918)",
    "_source_file": "s3a://datalake/bronze/part-000.csv",
}

RAW_SCHEMA_WITH_SOURCE = StructType(RAW_SCHEMA.fields + [StructField("_source_file", StringType(), True)])


@pytest.fixture(scope="session")
def spark():
    session = base_builder("unit-tests", master="local[2]").getOrCreate()
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


@pytest.fixture
def make_raw(spark):
    """Build a Bronze-like DataFrame: one row per dict of overrides applied to VALID_TRIP."""
    def _make_raw(*overrides: dict):
        rows = [{**VALID_TRIP, **override} for override in overrides]
        columns = SOURCE_COLUMNS + ["_source_file"]
        return spark.createDataFrame([tuple(row[c] for c in columns) for row in rows], RAW_SCHEMA_WITH_SOURCE)
    return _make_raw


@pytest.fixture
def make_silver(make_raw):
    """Run the Silver transformations on synthetic rows (all rows are expected to be valid)."""
    def _make_silver(*overrides: dict, year: int = 2025, month: int = 1):
        # Cached like in run_silver: without it, Spark inlines the validation expression
        # into every downstream filter and projection, and query planning blows up.
        flagged = parse_and_validate(make_raw(*overrides), year, month).cache()
        valid, _ = split_valid_and_rejected(flagged)
        return to_silver(deduplicate_trips(valid), year, month)
    return _make_silver
