"""
### Chicago Taxi Trips - medallion pipeline

Extracts one month of trips from the Chicago Data Portal (SODA API) and builds the
Bronze, Silver and Gold layers in MinIO. Trigger it manually ("Trigger DAG"); the
month and the extraction limits are run parameters.

Re-running a month is idempotent: every step replaces only that month's data.
The business logic lives in `src/taxi_pipeline`; this file only orchestrates it.
"""

from datetime import timedelta

import pendulum
from airflow.sdk import Param, dag, get_current_context, task


def _run_params() -> dict:
    return get_current_context()["params"]


@dag(
    dag_id="chicago_taxi_pipeline",
    schedule=None,
    start_date=pendulum.datetime(2025, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    doc_md=__doc__,
    tags=["chicago-taxi", "medallion"],
    default_args={
        "owner": "data-engineering",
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
        "execution_timeout": timedelta(hours=1),
    },
    params={
        "year": Param(2025, type="integer", minimum=2013, description="Year of the extracted month"),
        "month": Param(1, type="integer", minimum=1, maximum=12, description="Extracted month (1-12)"),
        "max_records": Param(
            None, type=["null", "integer"], minimum=1,
            description="Optional cap on the number of extracted trips (empty = the whole month)",
        ),
        "page_size": Param(50000, type="integer", minimum=1000, maximum=50000, description="Rows per API page"),
        "max_rejected_ratio": Param(
            0.10, type="number", minimum=0, maximum=1,
            description="Maximum share of rejected rows accepted by the final quality checks",
        ),
    },
)
def chicago_taxi_pipeline():
    # Imports are done inside the tasks: the DAG processor parses this file often
    # and does not need PySpark or the API client for that.

    @task(retries=3, retry_delay=timedelta(minutes=1), retry_exponential_backoff=True)
    def extract_to_bronze() -> dict:
        from taxi_pipeline.ingestion.extract import extract_month_to_bronze

        params = _run_params()
        return extract_month_to_bronze(
            params["year"], params["month"], max_records=params["max_records"], page_size=params["page_size"]
        )

    # Deterministic checks: retrying would give the same result.
    @task(retries=0)
    def validate_bronze() -> dict:
        from taxi_pipeline.quality.checks import validate_bronze as validate

        params = _run_params()
        return validate(params["year"], params["month"])

    @task
    def transform_to_silver() -> dict:
        from taxi_pipeline.processing.silver import run_silver

        params = _run_params()
        return run_silver(params["year"], params["month"])

    @task
    def aggregate_to_gold() -> dict:
        from taxi_pipeline.processing.gold import run_gold

        params = _run_params()
        return run_gold(params["year"], params["month"])

    @task(retries=0)
    def check_data_quality() -> dict:
        from taxi_pipeline.quality.checks import run_final_quality_checks

        params = _run_params()
        return run_final_quality_checks(params["year"], params["month"], params["max_rejected_ratio"])

    extract_to_bronze() >> validate_bronze() >> transform_to_silver() >> aggregate_to_gold() >> check_data_quality()


chicago_taxi_pipeline_dag = chicago_taxi_pipeline()
