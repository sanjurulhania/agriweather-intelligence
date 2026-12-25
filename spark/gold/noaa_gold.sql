-- Gold Layer: Daily Agro-Weather Intelligence Summary
CREATE SCHEMA IF NOT EXISTS workspace.agriweather_gold;

CREATE OR REPLACE TABLE workspace.agriweather_gold.daily_agro_weather_summary
USING DELTA
COMMENT 'Daily farm-operations weather summary and risk indicators derived from NOAA NWS Silver data'
AS
WITH daily AS (
  SELECT
    location_id,
    location_name,
    region,
    state,
    country,
    forecast_date_local,
    FIRST(primary_crops) AS primary_crops,
    COUNT(*) AS hours_observed,
    ROUND(MIN(temp_c), 2) AS temp_min_c,
    ROUND(MAX(temp_c), 2) AS temp_max_c,
    ROUND(AVG(temp_c), 2) AS temp_avg_c,
    ROUND(MIN(temp_f), 2) AS temp_min_f,
    ROUND(MAX(temp_f), 2) AS temp_max_f,
    ROUND(AVG(temp_f), 2) AS temp_avg_f,
    ROUND(MAX(temp_c) - MIN(temp_c), 2) AS diurnal_temp_range_c,
    ROUND(GREATEST(0.0, ((MIN(temp_c) + MAX(temp_c)) / 2.0) - 10.0), 2) AS gdd_base_10c,
    ROUND(AVG(dewpoint_c), 2) AS dewpoint_avg_c,
    ROUND(MIN(dewpoint_spread_c), 2) AS dewpoint_spread_min_c,
    ROUND(AVG(relative_humidity_pct), 1) AS humidity_avg_pct,
    ROUND(MAX(relative_humidity_pct), 1) AS humidity_max_pct,
    ROUND(AVG(precip_probability_pct), 1) AS precip_prob_avg_pct,
    ROUND(MAX(precip_probability_pct), 1) AS precip_prob_max_pct,
    ROUND(AVG(wind_speed_mph), 2) AS wind_speed_avg_mph,
    ROUND(MAX(wind_speed_mph), 2) AS wind_speed_max_mph,
    SUM(CASE WHEN frost_risk THEN 1 ELSE 0 END) AS frost_hours,
    SUM(CASE WHEN heat_stress_risk THEN 1 ELSE 0 END) AS heat_stress_hours,
    SUM(CASE WHEN high_precip_risk THEN 1 ELSE 0 END) AS high_precip_hours,
    SUM(
      CASE
        WHEN relative_humidity_pct >= 85.0 AND dewpoint_spread_c <= 2.5 THEN 1
        ELSE 0
      END
    ) AS fungal_risk_hours,
    SUM(
      CASE
        WHEN COALESCE(wind_speed_mph, 999.0) <= 10.0
         AND COALESCE(precip_probability_pct, 0.0) < 30.0 THEN 1
        ELSE 0
      END
    ) AS spray_window_hours
  FROM workspace.agriweather_silver.noaa_hourly
  GROUP BY
    location_id,
    location_name,
    region,
    state,
    country,
    forecast_date_local
)
SELECT
  *,
  (frost_hours > 0) AS has_frost_alert,
  (COALESCE(precip_prob_max_pct, 0.0) >= 60.0) AS irrigation_skip_candidate,
  CASE
    WHEN frost_hours >= 3 THEN 'HIGH_FROST_RISK'
    WHEN heat_stress_hours >= 3 THEN 'HIGH_HEAT_STRESS'
    WHEN COALESCE(precip_prob_max_pct, 0.0) >= 70.0 THEN 'HIGH_PRECIP_WATCH'
    WHEN fungal_risk_hours >= 6 THEN 'HIGH_FUNGAL_RISK'
    ELSE 'NORMAL'
  END AS advisory_status,
  current_timestamp() AS _gold_loaded_at
FROM daily;