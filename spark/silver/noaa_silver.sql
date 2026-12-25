-- Silver Layer: Clean, Typed, Deduplicated NOAA NWS Hourly Forecasts
CREATE SCHEMA IF NOT EXISTS workspace.agriweather_silver;

CREATE OR REPLACE TABLE workspace.agriweather_silver.noaa_hourly
USING DELTA
COMMENT 'Cleaned and standardized NOAA NWS hourly forecasts with agro-weather flags'
AS
WITH parsed AS (
  SELECT
    source,
    CAST(ingested_at AS TIMESTAMP) AS ingested_at_utc,
    location_id,
    location_name,
    region,
    state,
    country,
    CAST(latitude AS DOUBLE) AS latitude,
    CAST(longitude AS DOUBLE) AS longitude,
    primary_crops,
    grid_id,
    CAST(grid_x AS INT) AS grid_x,
    CAST(grid_y AS INT) AS grid_y,
    time_zone,
    CAST(period_number AS INT) AS period_number,
    CAST(start_time AS TIMESTAMP) AS start_time_utc,
    CAST(end_time AS TIMESTAMP) AS end_time_utc,
    CAST(substring(start_time, 1, 10) AS DATE) AS forecast_date_local,
    CAST(is_daytime AS BOOLEAN) AS is_daytime,
    CASE
      WHEN UPPER(temperature_unit) = 'F' THEN CAST(temperature AS DOUBLE)
      WHEN UPPER(temperature_unit) = 'C' THEN ROUND((CAST(temperature AS DOUBLE) * 9.0 / 5.0) + 32.0, 2)
    END AS temp_f,
    CASE
      WHEN UPPER(temperature_unit) = 'C' THEN CAST(temperature AS DOUBLE)
      WHEN UPPER(temperature_unit) = 'F' THEN ROUND((CAST(temperature AS DOUBLE) - 32.0) * 5.0 / 9.0, 2)
    END AS temp_c,
    ROUND(CAST(dewpoint_c AS DOUBLE), 2) AS dewpoint_c,
    ROUND((CAST(dewpoint_c AS DOUBLE) * 9.0 / 5.0) + 32.0, 2) AS dewpoint_f,
    CAST(relative_humidity_pct AS DOUBLE) AS relative_humidity_pct,
    CAST(precip_probability_pct AS DOUBLE) AS precip_probability_pct,
    wind_speed AS wind_speed_raw,
    TRY_CAST(NULLIF(regexp_extract(wind_speed, '([0-9]+(?:\\.[0-9]+)?)', 1), '') AS DOUBLE) AS wind_min_mph,
    TRY_CAST(NULLIF(regexp_extract(wind_speed, 'to\\s+([0-9]+(?:\\.[0-9]+)?)', 1), '') AS DOUBLE) AS wind_max_mph,
    wind_direction,
    TRIM(short_forecast) AS short_forecast,
    NULLIF(TRIM(detailed_forecast), '') AS detailed_forecast,
    _source_file,
    _bronze_loaded_at
  FROM workspace.agriweather_bronze.noaa_hourly
  WHERE _rescued_data IS NULL
    AND location_id IS NOT NULL
    AND start_time IS NOT NULL
    AND temperature IS NOT NULL
)
SELECT
  source,
  ingested_at_utc,
  location_id,
  location_name,
  region,
  state,
  country,
  latitude,
  longitude,
  primary_crops,
  grid_id,
  grid_x,
  grid_y,
  time_zone,
  period_number,
  start_time_utc,
  end_time_utc,
  forecast_date_local,
  is_daytime,
  temp_f,
  temp_c,
  dewpoint_c,
  dewpoint_f,
  ROUND(temp_c - dewpoint_c, 2) AS dewpoint_spread_c,
  relative_humidity_pct,
  precip_probability_pct,
  wind_speed_raw,
  ROUND(COALESCE((wind_min_mph + wind_max_mph) / 2.0, wind_min_mph), 2) AS wind_speed_mph,
  wind_direction,
  short_forecast,
  detailed_forecast,
  (temp_c <= 0.0) AS frost_risk,
  (temp_c >= 32.0) AS heat_stress_risk,
  (COALESCE(precip_probability_pct, 0.0) >= 60.0) AS high_precip_risk,
  _source_file,
  _bronze_loaded_at,
  current_timestamp() AS _silver_loaded_at
FROM parsed
WHERE (relative_humidity_pct IS NULL OR relative_humidity_pct BETWEEN 0 AND 100)
  AND (precip_probability_pct IS NULL OR precip_probability_pct BETWEEN 0 AND 100)
QUALIFY ROW_NUMBER() OVER (
  PARTITION BY location_id, start_time_utc
  ORDER BY ingested_at_utc DESC, _bronze_loaded_at DESC
) = 1;