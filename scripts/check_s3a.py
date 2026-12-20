"""Infrastructure smoke test: write and read back a tiny Parquet dataset on MinIO via Spark S3A.

Usage (inside the scheduler container): python scripts/check_s3a.py
"""

import logging

from taxi_pipeline.processing.spark_session import build_spark_session
from taxi_pipeline.settings import load_settings, s3a_path
from taxi_pipeline.storage import delete_prefix, ensure_bucket, get_s3_client

SMOKE_TEST_PREFIX = "_smoke_test/s3a"


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    settings = load_settings()
    s3 = get_s3_client(settings)
    ensure_bucket(s3, settings.datalake_bucket)

    path = s3a_path(settings.datalake_bucket, SMOKE_TEST_PREFIX)
    spark = build_spark_session("s3a-smoke-test", settings)
    try:
        spark.range(10).write.mode("overwrite").parquet(path)
        row_count = spark.read.parquet(path).count()
    finally:
        spark.stop()

    if row_count != 10:
        raise RuntimeError(f"Expected 10 rows at {path}, read {row_count}")
    delete_prefix(s3, settings.datalake_bucket, SMOKE_TEST_PREFIX)
    logging.info("S3A OK: wrote and read back %d rows at %s (test files removed)", row_count, path)


if __name__ == "__main__":
    main()
