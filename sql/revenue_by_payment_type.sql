-- Trips and revenue by payment type per month.
SELECT
    year,
    month,
    payment_type,
    trip_count,
    trip_share_pct,
    total_revenue,
    revenue_share_pct,
    avg_revenue_per_trip
FROM payment_type_summary
ORDER BY year, month, total_revenue DESC;
