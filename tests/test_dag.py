import importlib.util
from pathlib import Path

import pytest

pytest.importorskip("airflow")

DAG_FILE = Path(__file__).resolve().parent.parent / "dags" / "chicago_taxi_pipeline.py"
EXPECTED_ORDER = ["extract_to_bronze", "validate_bronze", "transform_to_silver", "aggregate_to_gold", "check_data_quality"]


@pytest.fixture(scope="module")
def dag():
    spec = importlib.util.spec_from_file_location("chicago_taxi_pipeline", DAG_FILE)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.chicago_taxi_pipeline_dag


def test_dag_tasks_run_in_sequence(dag):
    assert set(dag.task_ids) == set(EXPECTED_ORDER)
    for upstream, downstream in zip(EXPECTED_ORDER, EXPECTED_ORDER[1:]):
        assert dag.get_task(upstream).downstream_task_ids == {downstream}


def test_dag_is_manual_with_default_params(dag):
    assert dag.schedule is None or str(dag.timetable.summary).lower() in ("none", "never")
    assert dag.params["year"] == 2025
    assert dag.params["month"] == 1
    assert dag.params["max_records"] is None
