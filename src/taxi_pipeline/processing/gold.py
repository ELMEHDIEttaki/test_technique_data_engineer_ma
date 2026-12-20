"""Gold layer: business aggregates for the BI team, computed from Silver trips.

Revenue = `total_amount` (source field `trip_total`): the total charged for the trip,
i.e. fare + tips + tolls + extras. Only Silver trips are used, so every trip in Gold
has a non-null, non-negative total_amount and a valid duration and distance.
"""

import logging
from typing import Any

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from taxi_pipeline.processing.spark_session import build_spark_session
from taxi_pipeline.settings import (
    COMMUNITY_AREAS_KEY,
    SILVER_TRIPS_PREFIX,
    Settings,
    gold_prefix,
    load_settings,
    quality_prefix,
    s3a_path,
)
from taxi_pipeline.storage import delete_prefix, get_s3_client, put_json

logger = logging.getLogger(__name__)

PERIOD_COLUMNS = ["year", "month"]


def build_daily_revenue(trips: DataFrame) -> DataFrame:
    return (
        trips.groupBy(*PERIOD_COLUMNS, "trip_date")
        .agg(
            F.count("*").alias("trip_count"),
            F.sum("total_amount").alias("total_revenue"),
            F.sum("fare_amount").alias("total_fare"),
            F.sum("tip_amount").alias("total_tips"),
        )
        .withColumn("avg_revenue_per_trip", F.round(F.col("total_revenue") / F.col("trip_count"), 2))
        .select("trip_date", "trip_count", "total_revenue", "avg_revenue_per_trip",
                "total_fare", "total_tips", *PERIOD_COLUMNS)
    )


def build_daily_trip_duration(trips: DataFrame) -> DataFrame:
    return (
        trips.groupBy(*PERIOD_COLUMNS, "trip_date")
        .agg(
            F.count("*").alias("trip_count"),
            F.round(F.avg("trip_duration_seconds") / 60, 2).alias("avg_duration_minutes"),
            # Approximate median (exact on small groups): less sensitive to long outliers than the mean.
            F.round(F.percentile_approx("trip_duration_seconds", 0.5) / 60, 2).alias("median_duration_minutes"),
            F.round(F.avg("trip_distance_miles"), 2).alias("avg_distance_miles"),
        )
        .select("trip_date", "trip_count", "avg_duration_minutes", "median_duration_minutes",
                "avg_distance_miles", *PERIOD_COLUMNS)
    )


def prepare_community_areas(raw_areas: DataFrame) -> DataFrame:
    """Bronze reference (area_numbe, community) -> (pickup_community_area, community_area_name)."""
    return (
        raw_areas.select(
            F.expr("CAST(try_cast(area_numbe AS double) AS int)").alias("pickup_community_area"),
            F.initcap(F.trim("community")).alias("community_area_name"),
        )
        .where(F.col("pickup_community_area").isNotNull())
        .dropDuplicates(["pickup_community_area"])
    )


def build_top_pickup_zones(trips: DataFrame, community_areas: DataFrame) -> DataFrame:
    """All pickup community areas of the period, ranked by number of trips.

    Trips without a pickup community area (outside Chicago or not reported) are
    excluded from the ranking; their count is reported in the Gold metrics.
    """
    ranking = Window.partitionBy(*PERIOD_COLUMNS).orderBy(
        F.desc("trip_count"), F.desc("total_revenue"), F.asc("pickup_community_area")
    )
    return (
        trips.where(F.col("pickup_community_area").isNotNull())
        .groupBy(*PERIOD_COLUMNS, "pickup_community_area")
        .agg(F.count("*").alias("trip_count"), F.sum("total_amount").alias("total_revenue"))
        .join(F.broadcast(community_areas), "pickup_community_area", "left")
        .withColumn("pickup_rank", F.row_number().over(ranking))
        .withColumn("avg_revenue_per_trip", F.round(F.col("total_revenue") / F.col("trip_count"), 2))
        .select("pickup_rank", "pickup_community_area", "community_area_name", "trip_count",
                "total_revenue", "avg_revenue_per_trip", *PERIOD_COLUMNS)
    )


def build_payment_type_summary(trips: DataFrame) -> DataFrame:
    period = Window.partitionBy(*PERIOD_COLUMNS)
    return (
        trips.withColumn("payment_type", F.coalesce(F.col("payment_type"), F.lit("Unknown")))
        .groupBy(*PERIOD_COLUMNS, "payment_type")
        .agg(F.count("*").alias("trip_count"), F.sum("total_amount").alias("total_revenue"))
        .withColumn("trip_share_pct",
                    F.round(F.try_divide(100 * F.col("trip_count"), F.sum("trip_count").over(period)), 2))
        .withColumn("revenue_share_pct",
                    F.round(F.try_divide(100 * F.col("total_revenue"), F.sum("total_revenue").over(period)), 2))
        .withColumn("avg_revenue_per_trip", F.round(F.col("total_revenue") / F.col("trip_count"), 2))
        .select("payment_type", "trip_count", "trip_share_pct", "total_revenue", "revenue_share_pct",
                "avg_revenue_per_trip", *PERIOD_COLUMNS)
    )


def read_community_areas(spark: SparkSession, path: str) -> DataFrame:
    raw_areas = spark.read.option("header", True).option("escape", '"').csv(path)
    return prepare_community_areas(raw_areas)


def run_gold(year: int, month: int, settings: Settings | None = None) -> dict[str, Any]:
    settings = settings or load_settings()
    bucket = settings.datalake_bucket
    s3 = get_s3_client(settings)
    spark = build_spark_session(f"gold-{year}-{month:02d}", settings)
    try:
        trips = (
            spark.read.parquet(s3a_path(bucket, SILVER_TRIPS_PREFIX))
            .where((F.col("year") == year) & (F.col("month") == month))
            .cache()
        )
        input_rows = trips.count()
        if input_rows == 0:
            raise RuntimeError(f"No Silver trips for {year}-{month:02d}: run the Silver step first")

        community_areas = read_community_areas(spark, s3a_path(bucket, COMMUNITY_AREAS_KEY))
        tables = {
            "daily_revenue": build_daily_revenue(trips),
            "daily_trip_duration": build_daily_trip_duration(trips),
            "top_pickup_zones": build_top_pickup_zones(trips, community_areas),
            "payment_type_summary": build_payment_type_summary(trips),
        }

        table_rows = {}
        for name, df in tables.items():
            # Same reason as in Silver: clear the month before the dynamic overwrite.
            delete_prefix(s3, bucket, f"{gold_prefix(name)}/year={year}/month={month}/")
            df.coalesce(1).write.mode("overwrite").partitionBy(*PERIOD_COLUMNS).parquet(
                s3a_path(bucket, gold_prefix(name))
            )
            table_rows[name] = df.count()
            logger.info("Wrote gold table %s: %d rows", name, table_rows[name])

        metrics = {
            "year": year,
            "month": month,
            "input_rows": input_rows,
            "trips_without_pickup_area": trips.where(F.col("pickup_community_area").isNull()).count(),
            "pickup_areas_without_name": tables["top_pickup_zones"]
            .where(F.col("community_area_name").isNull()).count(),
            "table_rows": table_rows,
        }
        put_json(s3, bucket, f"{quality_prefix(year, month)}/gold_metrics.json", metrics)
        return metrics
    finally:
        spark.stop()
