from __future__ import annotations

import json
import logging
import os
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import requests
from dotenv import load_dotenv
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

load_dotenv()

BASE_URL = "https://api.weather.gov"
DEFAULT_USER_AGENT = (
    "agriweather-intelligence/1.0 "
    "(https://github.com/sanjurulhania/agriweather-intelligence)"
)
PROJECT_ROOT = Path(__file__).resolve().parent.parent
LOCATIONS_PATH = PROJECT_ROOT / "config" / "locations.json"
OUTPUT_DIR = PROJECT_ROOT / "data" / "raw" / "noaa"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)
logger = logging.getLogger(__name__)


def build_session(user_agent: str | None = None) -> requests.Session:
    """Create a requests session with NWS headers and retry policy."""
    session = requests.Session()
    session.headers.update(
        {
            "User-Agent": user_agent or os.getenv("NOAA_USER_AGENT", DEFAULT_USER_AGENT),
            "Accept": "application/geo+json",
        }
    )
    retry = Retry(
        total=3,
        backoff_factor=1.0,
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=["GET"],
    )
    adapter = HTTPAdapter(max_retries=retry)
    session.mount("https://", adapter)
    return session


def load_locations(path: Path = LOCATIONS_PATH) -> list[dict[str, Any]]:
    """Load target locations from JSON config."""
    with path.open("r", encoding="utf-8") as fh:
        locations = json.load(fh)
    if not isinstance(locations, list) or not locations:
        raise ValueError(f"Expected non-empty list in {path}")
    return locations


def fetch_point_metadata(
    session: requests.Session,
    latitude: float,
    longitude: float,
    timeout: int = 20,
) -> dict[str, Any]:
    """Fetch NOAA NWS grid metadata for a lat/lon pair."""
    url = f"{BASE_URL}/points/{round(latitude, 4)},{round(longitude, 4)}"
    response = session.get(url, timeout=timeout)
    response.raise_for_status()
    return response.json()["properties"]


def fetch_hourly_forecast(
    session: requests.Session,
    forecast_hourly_url: str,
    timeout: int = 20,
) -> list[dict[str, Any]]:
    """Fetch hourly forecast periods from a NOAA forecastHourly URL."""
    response = session.get(forecast_hourly_url, timeout=timeout)
    response.raise_for_status()
    return response.json()["properties"]["periods"]


def transform_periods_to_records(
    location: dict[str, Any],
    point_props: dict[str, Any],
    periods: list[dict[str, Any]],
    ingested_at: str,
) -> list[dict[str, Any]]:
    """Flatten NOAA hourly periods into Bronze-ready JSONL records."""
    records: list[dict[str, Any]] = []
    for period in periods:
        dewpoint = (period.get("dewpoint") or {}).get("value")
        humidity = (period.get("relativeHumidity") or {}).get("value")
        precip = (period.get("probabilityOfPrecipitation") or {}).get("value")

        records.append(
            {
                "source": "noaa_nws",
                "ingested_at": ingested_at,
                "location_id": location["location_id"],
                "location_name": location["name"],
                "region": location["region"],
                "state": location["state"],
                "country": location["country"],
                "latitude": location["latitude"],
                "longitude": location["longitude"],
                "primary_crops": location["primary_crops"],
                "grid_id": point_props.get("gridId"),
                "grid_x": point_props.get("gridX"),
                "grid_y": point_props.get("gridY"),
                "time_zone": point_props.get("timeZone"),
                "period_number": period.get("number"),
                "start_time": period.get("startTime"),
                "end_time": period.get("endTime"),
                "is_daytime": period.get("isDaytime"),
                "temperature": period.get("temperature"),
                "temperature_unit": period.get("temperatureUnit"),
                "dewpoint_c": dewpoint,
                "relative_humidity_pct": humidity,
                "precip_probability_pct": precip,
                "wind_speed": period.get("windSpeed"),
                "wind_direction": period.get("windDirection"),
                "short_forecast": period.get("shortForecast"),
                "detailed_forecast": period.get("detailedForecast"),
            }
        )
    return records


def write_jsonl(records: list[dict[str, Any]], output_path: Path) -> None:
    """Write records as newline-delimited JSON (JSONL)."""
    output_path.parent.mkdir(parents=True, exist_ok=True)
    with output_path.open("w", encoding="utf-8") as fh:
        for record in records:
            fh.write(json.dumps(record, ensure_ascii=False) + "\n")


def run_ingestion(
    locations_path: Path = LOCATIONS_PATH,
    output_dir: Path = OUTPUT_DIR,
    session: requests.Session | None = None,
) -> Path:
    """Ingest hourly NOAA NWS forecasts for all configured locations."""
    locations = load_locations(locations_path)
    now = datetime.now(timezone.utc)
    ingested_at = now.isoformat()
    output_path = output_dir / f"noaa_hourly_{now.strftime('%Y-%m-%d')}.jsonl"

    http = session or build_session()
    all_records: list[dict[str, Any]] = []
    failed_locations: list[str] = []

    for location in locations:
        loc_id = location["location_id"]
        try:
            logger.info("Fetching NOAA NWS data for %s", loc_id)
            point_props = fetch_point_metadata(
                http, location["latitude"], location["longitude"]
            )
            forecast_url = point_props["forecastHourly"]
            periods = fetch_hourly_forecast(http, forecast_url)
            records = transform_periods_to_records(
                location, point_props, periods, ingested_at
            )
            all_records.extend(records)
            logger.info("Collected %d hourly records for %s", len(records), loc_id)
        except Exception as exc:
            logger.error("Failed for %s: %s", loc_id, exc)
            failed_locations.append(loc_id)

    if not all_records:
        raise RuntimeError(
            f"No NOAA records ingested. Failed locations: {failed_locations}"
        )

    write_jsonl(all_records, output_path)
    logger.info(
        "Wrote %d total records to %s (failed=%d)",
        len(all_records),
        output_path,
        len(failed_locations),
    )
    return output_path


def main() -> int:
    try:
        run_ingestion()
        return 0
    except Exception as exc:
        logger.error("NOAA ingestion aborted: %s", exc)
        return 1


if __name__ == "__main__":
    sys.exit(main())