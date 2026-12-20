from taxi_pipeline.processing.silver import SOURCE_COLUMNS
from taxi_pipeline.quality.checks import check_silver_metrics, missing_source_columns

GOOD_METRICS = {
    "input_rows": 1000,
    "output_rows": 950,
    "rejected_rows": 40,
    "duplicate_rows": 10,
    "output_null_counts": {"trip_id": 0, "total_amount": 0, "pickup_community_area": 30},
}


def test_missing_source_columns():
    assert missing_source_columns(SOURCE_COLUMNS) == []
    assert missing_source_columns([c for c in SOURCE_COLUMNS if c != "trip_total"]) == ["trip_total"]


def test_good_silver_metrics_pass():
    # Nulls in pickup_community_area are allowed (trips outside Chicago).
    assert check_silver_metrics(GOOD_METRICS, bronze_rows=1000, max_rejected_ratio=0.10) == []


def test_rejected_ratio_above_threshold_fails():
    failures = check_silver_metrics(GOOD_METRICS, bronze_rows=1000, max_rejected_ratio=0.01)

    assert len(failures) == 1
    assert "Rejected ratio 4.00%" in failures[0]


def test_row_counts_must_add_up():
    metrics = {**GOOD_METRICS, "output_rows": 900}

    assert any("do not add up" in failure for failure in check_silver_metrics(metrics, 1000, 0.10))


def test_silver_must_read_every_bronze_row():
    assert any("Bronze contains 1200" in failure for failure in check_silver_metrics(GOOD_METRICS, 1200, 0.10))


def test_nulls_in_required_columns_fail():
    metrics = {**GOOD_METRICS, "output_null_counts": {"trip_id": 0, "total_amount": 3}}

    assert any("total_amount" in failure for failure in check_silver_metrics(metrics, 1000, 0.10))
