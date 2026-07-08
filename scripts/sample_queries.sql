-- ============================================================================
-- Analyst starter queries — run with the DuckDB CLI from the repo root:
--     duckdb -c ".read scripts/sample_queries.sql"
-- ============================================================================

-- 1. Does rain reduce bike activity? Fleet-wide dry vs wet comparison.
SELECT
    hour_weather_condition,
    count(*)                          AS station_hours,
    round(avg(avg_utilization_rate), 3) AS avg_utilization,
    round(avg(activity_proxy), 2)     AS avg_activity_per_hour
FROM 'data/gold/fact_hourly_station_weather.parquet'
WHERE hour_weather_condition IS NOT NULL
GROUP BY 1
ORDER BY 1;

-- 2. Top 10 stations most affected by precipitation.
SELECT station_id, station_name, avg_utilization_dry, avg_utilization_wet,
       utilization_change_wet, activity_dropoff_pct, impact_score
FROM 'data/gold/station_weather_impact.parquet'
ORDER BY impact_rank
LIMIT 10;

-- 3. Daily trend: weather severity vs mobility.
SELECT date, weather_severity, avg_temperature_c, total_precipitation_mm,
       avg_utilization_rate, total_activity_proxy, active_stations
FROM 'data/gold/daily_weather_mobility_summary.parquet'
ORDER BY date;

-- 4. Hourly profile: how does activity move with temperature through the day?
SELECT
    extract(hour FROM snapshot_hour)  AS hour_utc,
    round(avg(temperature_c), 1)      AS avg_temp_c,
    round(avg(precipitation_mm), 2)   AS avg_precip_mm,
    round(avg(avg_utilization_rate), 3) AS avg_utilization,
    round(sum(activity_proxy), 0)     AS total_activity
FROM 'data/gold/fact_hourly_station_weather.parquet'
GROUP BY 1
ORDER BY 1;

-- 5. Pipeline health over time.
SELECT run_date, validation_status, records_processed, records_rejected,
       records_passed, join_coverage_pct, reject_pct
FROM 'data/gold/data_quality_summary.parquet'
ORDER BY run_date DESC;
