"""Runtime configuration (environment variables, see .env.example) and data lake layout."""

import os
from dataclasses import dataclass

SOURCE_NAME = "chicago_taxi"


def _required(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        raise RuntimeError(f"Missing required environment variable: {name}")
    return value


@dataclass(frozen=True)
class Settings:
    s3_endpoint_url: str
    s3_access_key: str
    s3_secret_key: str
    s3_region: str
    datalake_bucket: str
    soda_base_url: str
    soda_dataset_id: str
    soda_app_token: str | None
    soda_page_size: int
    soda_timeout_seconds: int
    soda_max_retries: int
    spark_driver_memory: str


def load_settings() -> Settings:
    return Settings(
        s3_endpoint_url=_required("S3_ENDPOINT_URL"),
        s3_access_key=_required("S3_ACCESS_KEY"),
        s3_secret_key=_required("S3_SECRET_KEY"),
        # MinIO ignores the region, but the AWS SDKs require one.
        s3_region=os.environ.get("S3_REGION", "us-east-1"),
        datalake_bucket=os.environ.get("DATALAKE_BUCKET", "datalake"),
        soda_base_url=os.environ.get("SODA_BASE_URL", "https://data.cityofchicago.org"),
        soda_dataset_id=os.environ.get("SODA_DATASET_ID", "ajtu-isnz"),
        soda_app_token=os.environ.get("SODA_APP_TOKEN") or None,
        soda_page_size=int(os.environ.get("SODA_PAGE_SIZE", "50000")),
        soda_timeout_seconds=int(os.environ.get("SODA_TIMEOUT_SECONDS", "300")),
        soda_max_retries=int(os.environ.get("SODA_MAX_RETRIES", "5")),
        spark_driver_memory=os.environ.get("SPARK_DRIVER_MEMORY", "3g"),
    )


# --- Data lake layout -------------------------------------------------------
# Object keys are relative to the bucket; Spark paths use the s3a:// scheme.

COMMUNITY_AREAS_KEY = "bronze/source=chicago_community_areas/community_areas.csv"
SILVER_TRIPS_PREFIX = f"silver/{SOURCE_NAME}/trips"
SILVER_QUARANTINE_PREFIX = f"silver/{SOURCE_NAME}/trips_quarantine"
GOLD_TABLES = ("daily_revenue", "daily_trip_duration", "top_pickup_zones", "payment_type_summary")


def bronze_prefix(year: int, month: int) -> str:
    return f"bronze/source={SOURCE_NAME}/year={year}/month={month:02d}"


def gold_prefix(table_name: str) -> str:
    return f"gold/{SOURCE_NAME}/{table_name}"


def quality_prefix(year: int, month: int) -> str:
    return f"quality/{SOURCE_NAME}/year={year}/month={month:02d}"


def s3a_path(bucket: str, key: str) -> str:
    return f"s3a://{bucket}/{key}"
