from datetime import date, datetime
from decimal import Decimal

import pytest

from taxi_pipeline.processing.silver import (
    SILVER_COLUMNS,
    deduplicate_trips,
    null_counts,
    parse_and_validate,
    rejection_reason_counts,
    split_valid_and_rejected,
    to_quarantine,
    to_silver,
)


def reasons_for(make_raw, override: dict) -> list[str]:
    return parse_and_validate(make_raw(override), 2025, 1).first()["rejection_reasons"]


def test_valid_trip_is_typed_and_has_no_rejection_reason(make_raw):
    row = parse_and_validate(make_raw({}), 2025, 1).first()

    assert row["rejection_reasons"] == []
    assert row["trip_start_timestamp"] == datetime(2025, 1, 10, 8, 0)
    assert row["trip_end_timestamp"] == datetime(2025, 1, 10, 8, 15)
    assert row["trip_duration_seconds"] == 900
    assert row["trip_distance_miles"] == 3.5
    assert row["pickup_community_area"] == 8
    assert row["fare_amount"] == Decimal("12.25")
    assert row["total_amount"] == Decimal("15.25")


def test_timestamps_are_parsed_without_time_zone_shift(make_raw):
    row = parse_and_validate(make_raw({"trip_start_timestamp": "2025-01-31T23:45:00.000",
                                       "trip_end_timestamp": "2025-02-01T00:15:00.000"}), 2025, 1).first()

    assert row["trip_start_timestamp"] == datetime(2025, 1, 31, 23, 45)
    assert row["trip_end_timestamp"] == datetime(2025, 2, 1, 0, 15)
    assert row["rejection_reasons"] == []


def test_unparseable_timestamp_is_rejected(make_raw):
    assert "missing_or_invalid_trip_start_timestamp" in reasons_for(make_raw, {"trip_start_timestamp": "10/01/2025 08:00"})


def test_unparseable_number_is_reported_by_column(make_raw):
    reasons = reasons_for(make_raw, {"trip_miles": "abc"})

    assert "unparseable_trip_miles" in reasons
    assert "invalid_trip_distance" in reasons


def test_blank_values_are_nulls_not_parse_errors(make_raw):
    reasons = reasons_for(make_raw, {"trip_total": "  "})

    assert reasons == ["missing_total_amount"]


def test_missing_optional_values_are_accepted(make_raw):
    reasons = reasons_for(make_raw, {"pickup_community_area": None, "tips": None, "payment_type": None})

    assert reasons == []


@pytest.mark.parametrize(
    "override, expected_reason",
    [
        ({"trip_id": None}, "missing_trip_id"),
        ({"trip_end_timestamp": None}, "missing_or_invalid_trip_end_timestamp"),
        ({"trip_end_timestamp": "2025-01-10T07:45:00.000"}, "trip_end_before_start"),
        ({"trip_start_timestamp": "2025-02-01T00:00:00.000", "trip_end_timestamp": "2025-02-01T00:15:00.000"},
         "outside_extraction_period"),
        ({"trip_seconds": "0"}, "invalid_trip_duration"),
        ({"trip_seconds": None}, "invalid_trip_duration"),
        ({"trip_seconds": "90000"}, "invalid_trip_duration"),
        ({"trip_miles": "-1"}, "invalid_trip_distance"),
        ({"trip_miles": "900"}, "invalid_trip_distance"),
        ({"tips": "-2.00"}, "negative_amount"),
        ({"trip_total": "-5"}, "negative_amount"),
        ({"trip_total": "5000"}, "total_amount_above_limit"),
    ],
)
def test_invalid_trips_are_flagged(make_raw, override, expected_reason):
    assert expected_reason in reasons_for(make_raw, override)


def test_zero_mile_trip_is_valid(make_raw):
    assert reasons_for(make_raw, {"trip_miles": "0"}) == []


def test_split_keeps_every_row(make_raw):
    flagged = parse_and_validate(
        make_raw({"trip_id": "a"}, {"trip_id": "b"}, {"trip_id": "c", "trip_seconds": "0"}), 2025, 1
    ).cache()  # same as run_silver: keeps the validation expression out of downstream plans
    valid, rejected = split_valid_and_rejected(flagged)

    assert valid.count() == 2
    assert rejected.count() == 1
    assert rejection_reason_counts(rejected) == {"invalid_trip_duration": 1}


def test_quarantine_keeps_original_values_and_reasons(make_raw):
    _, rejected = split_valid_and_rejected(parse_and_validate(make_raw({"trip_miles": "abc"}), 2025, 1))
    row = to_quarantine(rejected, 2025, 1).first()

    assert row["trip_miles"] == "abc"
    assert "unparseable_trip_miles" in row["rejection_reasons"]
    assert (row["year"], row["month"]) == (2025, 1)


def test_duplicates_are_removed_on_trip_id(make_raw):
    flagged = parse_and_validate(
        make_raw(
            {"trip_id": "dup", "_source_file": "part-001.csv", "trip_total": "99.00"},
            {"trip_id": "dup", "_source_file": "part-000.csv"},
            {"trip_id": "unique"},
        ),
        2025, 1,
    ).cache()  # same as run_silver
    valid, _ = split_valid_and_rejected(flagged)
    deduplicated = deduplicate_trips(valid)

    assert deduplicated.count() == 2
    kept = deduplicated.where("trip_id = 'dup'").first()
    assert kept["_source_file"] == "part-000.csv"


def test_silver_output_columns_and_partitions(make_silver):
    row = make_silver({}).first()

    assert list(row.asDict()) == SILVER_COLUMNS
    assert row["trip_date"] == date(2025, 1, 10)
    assert (row["year"], row["month"]) == (2025, 1)


def test_null_counts(make_silver):
    silver = make_silver({"trip_id": "a"}, {"trip_id": "b", "pickup_community_area": None})

    assert null_counts(silver, ["trip_id", "pickup_community_area"]) == {"trip_id": 0, "pickup_community_area": 1}
