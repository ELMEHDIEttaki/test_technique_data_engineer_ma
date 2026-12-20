from datetime import date
from decimal import Decimal

import pytest

from taxi_pipeline.processing.gold import (
    build_daily_revenue,
    build_daily_trip_duration,
    build_payment_type_summary,
    build_top_pickup_zones,
    prepare_community_areas,
)

DAY_10 = {"trip_start_timestamp": "2025-01-10T08:00:00.000", "trip_end_timestamp": "2025-01-10T08:30:00.000"}
DAY_11 = {"trip_start_timestamp": "2025-01-11T09:00:00.000", "trip_end_timestamp": "2025-01-11T09:30:00.000"}


def test_daily_revenue(make_silver):
    trips = make_silver(
        {**DAY_10, "trip_id": "a", "trip_total": "15.25", "fare": "12.25", "tips": "2.00"},
        {**DAY_10, "trip_id": "b", "trip_total": "20.00", "fare": "16.00", "tips": "3.00"},
        {**DAY_11, "trip_id": "c", "trip_total": "10.00", "fare": "10.00", "tips": "0"},
    )
    rows = {row["trip_date"]: row for row in build_daily_revenue(trips).collect()}

    day = rows[date(2025, 1, 10)]
    assert day["trip_count"] == 2
    assert day["total_revenue"] == Decimal("35.25")
    assert day["avg_revenue_per_trip"] == Decimal("17.63")  # 17.625 rounded half up
    assert day["total_fare"] == Decimal("28.25")
    assert day["total_tips"] == Decimal("5.00")
    assert rows[date(2025, 1, 11)]["trip_count"] == 1


def test_daily_trip_duration(make_silver):
    trips = make_silver(
        {**DAY_10, "trip_id": "a", "trip_seconds": "600", "trip_miles": "2.0"},
        {**DAY_10, "trip_id": "b", "trip_seconds": "1200", "trip_miles": "4.0"},
        {**DAY_10, "trip_id": "c", "trip_seconds": "3600", "trip_miles": "9.0"},
    )
    row = build_daily_trip_duration(trips).first()

    assert row["trip_count"] == 3
    assert row["avg_duration_minutes"] == 30.0   # (600 + 1200 + 3600) / 3 / 60
    assert row["median_duration_minutes"] == 20.0
    assert row["avg_distance_miles"] == 5.0


def test_prepare_community_areas(spark):
    raw = spark.createDataFrame(
        [("8", "NEAR NORTH SIDE"), ("32", " LOOP "), ("x", "INVALID")], ["area_numbe", "community"]
    )
    rows = {row["pickup_community_area"]: row["community_area_name"] for row in prepare_community_areas(raw).collect()}

    assert rows == {8: "Near North Side", 32: "Loop"}


def test_top_pickup_zones_ranking(spark, make_silver):
    trips = make_silver(
        {"trip_id": "a", "pickup_community_area": "8", "trip_total": "10.00"},
        {"trip_id": "b", "pickup_community_area": "8", "trip_total": "10.00"},
        {"trip_id": "c", "pickup_community_area": "32", "trip_total": "50.00"},
        {"trip_id": "d", "pickup_community_area": "76", "trip_total": "30.00"},
        {"trip_id": "e", "pickup_community_area": None, "trip_total": "10.00"},
    )
    areas = spark.createDataFrame([(8, "Near North Side"), (32, "Loop")], "pickup_community_area int, community_area_name string")
    rows = build_top_pickup_zones(trips, areas).orderBy("pickup_rank").collect()

    # Most trips first; equal trip counts are ordered by revenue. Trips without area are excluded.
    assert [(r["pickup_rank"], r["pickup_community_area"]) for r in rows] == [(1, 8), (2, 32), (3, 76)]
    assert rows[0]["community_area_name"] == "Near North Side"
    assert rows[0]["trip_count"] == 2
    assert rows[0]["total_revenue"] == Decimal("20.00")
    assert rows[2]["community_area_name"] is None


def test_top_pickup_zones_ties_are_ranked_deterministically(spark, make_silver):
    trips = make_silver(
        {"trip_id": "a", "pickup_community_area": "32"},
        {"trip_id": "b", "pickup_community_area": "8"},
    )
    areas = spark.createDataFrame([], "pickup_community_area int, community_area_name string")
    rows = build_top_pickup_zones(trips, areas).orderBy("pickup_rank").collect()

    assert [(r["pickup_rank"], r["pickup_community_area"]) for r in rows] == [(1, 8), (2, 32)]


def test_payment_type_summary(make_silver):
    trips = make_silver(
        {"trip_id": "a", "payment_type": "Credit Card", "trip_total": "30.00"},
        {"trip_id": "b", "payment_type": "Credit Card", "trip_total": "30.00"},
        {"trip_id": "c", "payment_type": "Cash", "trip_total": "40.00"},
        {"trip_id": "d", "payment_type": None, "trip_total": "0.00"},
    )
    rows = {row["payment_type"]: row for row in build_payment_type_summary(trips).collect()}

    assert set(rows) == {"Credit Card", "Cash", "Unknown"}
    assert rows["Credit Card"]["trip_count"] == 2
    assert rows["Credit Card"]["trip_share_pct"] == 50.0
    assert rows["Credit Card"]["revenue_share_pct"] == Decimal("60.00")
    assert rows["Cash"]["avg_revenue_per_trip"] == Decimal("40.00")
    assert sum(row["trip_share_pct"] for row in rows.values()) == pytest.approx(100.0)
