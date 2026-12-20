-- Top 10 pickup community areas per month.
SELECT
    year,
    month,
    pickup_rank,
    pickup_community_area,
    community_area_name,
    trip_count,
    total_revenue,
    avg_revenue_per_trip
FROM top_pickup_zones
WHERE pickup_rank <= 10
ORDER BY year, month, pickup_rank;
