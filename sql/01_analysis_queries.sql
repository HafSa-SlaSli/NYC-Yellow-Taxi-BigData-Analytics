-- ============================================================
-- NYC Yellow Taxi Big Data Analytics
-- Analytical SQL queries used in the project
-- ============================================================


-- ============================================================
-- 1. Top 10 pickup zones
-- ============================================================

SELECT
    pickup_borough,
    pickup_zone,
    total_trips,
    avg_trip_distance,
    avg_trip_duration_minutes,
    avg_total_amount,
    total_amount
FROM dbw_taxi_bigdata_hafsa26.taxi_analytics.gold_pickup_zone_2024_01
ORDER BY total_trips DESC
LIMIT 10;


-- ============================================================
-- 2. Final Machine Learning evaluation metrics
-- Linear Regression after non-negative post-processing
-- ============================================================

WITH predictions AS (
    SELECT
        actual_trip_count,
        prediction_nonnegative,
        AVG(actual_trip_count) OVER () AS mean_actual
    FROM dbw_taxi_bigdata_hafsa26.taxi_analytics.gold_ml_predictions_lr_2024_01
)

SELECT
    ROUND(
        SQRT(
            AVG(
                POWER(actual_trip_count - prediction_nonnegative, 2)
            )
        ),
        4
    ) AS final_rmse,

    ROUND(
        AVG(
            ABS(actual_trip_count - prediction_nonnegative)
        ),
        4
    ) AS final_mae,

    ROUND(
        1 -
        SUM(
            POWER(actual_trip_count - prediction_nonnegative, 2)
        )
        /
        SUM(
            POWER(actual_trip_count - mean_actual, 2)
        ),
        4
    ) AS final_r2

FROM predictions;