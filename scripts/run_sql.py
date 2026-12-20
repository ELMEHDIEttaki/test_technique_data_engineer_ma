"""Run SQL files against the Gold datasets with DuckDB.

The Gold tables are exposed as views: daily_revenue, daily_trip_duration,
top_pickup_zones, payment_type_summary.

Usage (inside the scheduler container):
    python scripts/run_sql.py                         # every file in sql/
    python scripts/run_sql.py sql/daily_revenue.sql   # one or more files
"""

import sys
from pathlib import Path

from taxi_pipeline.gold_sql import connect_to_gold
from taxi_pipeline.settings import load_settings

SQL_DIR = Path(__file__).resolve().parent.parent / "sql"


def main(paths: list[str]) -> None:
    sql_files = [Path(path) for path in paths] or sorted(SQL_DIR.glob("*.sql"))
    connection = connect_to_gold(load_settings())
    try:
        for sql_file in sql_files:
            print(f"\n=== {sql_file.name} ===")
            connection.sql(sql_file.read_text(encoding="utf-8")).show(max_rows=100)
    finally:
        connection.close()


if __name__ == "__main__":
    main(sys.argv[1:])
