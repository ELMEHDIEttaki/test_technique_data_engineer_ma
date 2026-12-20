-- Average trip duration and distance per day of the week.
-- Daily averages are weighted by their number of trips to get exact averages per weekday.
SELECT
    dayname(trip_date) AS day_of_week,
    sum(trip_count) AS trip_count,
    round(sum(avg_duration_minutes * trip_count) / sum(trip_count), 2) AS avg_duration_minutes,
    round(sum(avg_distance_miles * trip_count) / sum(trip_count), 2) AS avg_distance_miles
FROM daily_trip_duration
GROUP BY dayname(trip_date), isodow(trip_date)
ORDER BY isodow(trip_date);
