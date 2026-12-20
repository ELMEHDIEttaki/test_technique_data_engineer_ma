"""SparkSession in local mode, configured to read and write MinIO through S3A."""

import os

from pyspark.sql import SparkSession

from taxi_pipeline.settings import Settings, load_settings


def base_builder(app_name: str, master: str = "local[*]") -> SparkSession.Builder:
    """Settings shared by the pipeline and the unit tests (no storage configuration)."""
    return (
        SparkSession.builder
        .appName(app_name)
        .master(master)
        # Source timestamps have no time zone (Chicago local time): parse them as
        # TIMESTAMP_NTZ so that no implicit time zone conversion is ever applied.
        .config("spark.sql.timestampType", "TIMESTAMP_NTZ")
        .config("spark.sql.session.timeZone", "UTC")
        # A few hundred thousand rows: the default of 200 shuffle partitions only
        # produces many tiny tasks and files.
        .config("spark.sql.shuffle.partitions", "8")
        # Overwrite only the partitions present in the written DataFrame, so that
        # re-running one month does not erase the other months.
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.ui.enabled", "false")
    )


def build_spark_session(app_name: str, settings: Settings | None = None) -> SparkSession:
    settings = settings or load_settings()
    use_ssl = settings.s3_endpoint_url.startswith("https")
    spark = (
        base_builder(app_name, master=os.environ.get("SPARK_MASTER", "local[*]"))
        .config("spark.driver.memory", settings.spark_driver_memory)
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.endpoint", settings.s3_endpoint_url)
        .config("spark.hadoop.fs.s3a.endpoint.region", settings.s3_region)
        .config("spark.hadoop.fs.s3a.access.key", settings.s3_access_key)
        .config("spark.hadoop.fs.s3a.secret.key", settings.s3_secret_key)
        .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", str(use_ssl).lower())
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark
