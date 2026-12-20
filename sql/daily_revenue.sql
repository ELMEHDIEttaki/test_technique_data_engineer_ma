-- Daily revenue evolution, with the change versus the previous day.
SELECT
    trip_date,
    trip_count,
    total_revenue,
    avg_revenue_per_trip,
    total_revenue - lag(total_revenue) OVER (ORDER BY trip_date) AS revenue_change_vs_previous_day
FROM daily_revenue
ORDER BY trip_date;
