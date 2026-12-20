"""DuckDB access to the Gold Parquet datasets stored on MinIO (one view per Gold table)."""

from urllib.parse import urlparse

import duckdb

from taxi_pipeline.settings import GOLD_TABLES, Settings, gold_prefix


def _sql_string(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def connect_to_gold(settings: Settings) -> duckdb.DuckDBPyConnection:
    endpoint = urlparse(settings.s3_endpoint_url)
    connection = duckdb.connect()
    connection.execute("LOAD httpfs")
    connection.execute(f"""
        CREATE SECRET minio (
            TYPE s3,
            KEY_ID {_sql_string(settings.s3_access_key)},
            SECRET {_sql_string(settings.s3_secret_key)},
            ENDPOINT {_sql_string(endpoint.netloc)},
            REGION {_sql_string(settings.s3_region)},
            URL_STYLE 'path',
            USE_SSL {str(endpoint.scheme == "https").lower()}
        )
    """)
    for table in GOLD_TABLES:
        # Layout written by Spark: <table>/year=YYYY/month=M/part-*.parquet
        location = f"s3://{settings.datalake_bucket}/{gold_prefix(table)}/*/*/*.parquet"
        connection.execute(
            f"CREATE VIEW {table} AS SELECT * FROM read_parquet({_sql_string(location)}, hive_partitioning = true)"
        )
    return connection
