-- Bronze Layer: Raw NOAA NWS Hourly Forecast JSONL -> Delta Table
CREATE SCHEMA IF NOT EXISTS workspace.agriweather_bronze;

CREATE OR REPLACE TABLE workspace.agriweather_bronze.noaa_hourly
USING DELTA
TBLPROPERTIES ('delta.columnMapping.mode' = 'name')
COMMENT 'Raw NOAA NWS hourly forecast records ingested from Unity Catalog Volume'
AS
SELECT
  *,
  _metadata.file_path AS _source_file,
  current_timestamp() AS _bronze_loaded_at
FROM read_files(
  '/Volumes/workspace/agriweather/raw_data/noaa/',
  format => 'json',
  rescuedDataColumn => '_rescued_data'
);