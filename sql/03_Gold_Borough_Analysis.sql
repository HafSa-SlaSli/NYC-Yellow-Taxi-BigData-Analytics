SELECT
    pickup_borough,
    total_trips,
    avg_trip_distance,
    avg_trip_duration_minutes,
    avg_total_amount,
    total_amount
FROM dbw_taxi_bigdata_hafsa26.taxi_analytics.gold_borough_2024_01
ORDER BY total_trips DESC;