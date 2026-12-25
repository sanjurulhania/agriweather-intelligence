from __future__ import annotations

import logging
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import requests

from ingestion.noaa_ingest import (
    LOCATIONS_PATH,
    PROJECT_ROOT,
    build_session,
    load_locations,
    write_jsonl,
)

NASA_BASE_URL = "https://power.larc.nasa.gov/api/temporal/daily/point"
NASA_PARAMETERS = (
    "T2M",
    "T2M_MAX",
    "T2M_MIN",
    "PRECTOTCORR",
    "RH2M",
    "ALLSKY_SFC_SW_DWN",
    "WS2M",
)
OUTPUT_DIR = PROJECT_ROOT / "data" / "raw" / "nasa"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)
logger = logging.getLogger(__name__)


def build_nasa_session() -> requests.Session:
    """Reuse retry session with JSON Accept header for NASA POWER."""
    session = build_session()
    session.headers["Accept"] = "application/json"
    return session


def fetch_nasa_daily(
    session: requests.Session,
    latitude: float,
    longitude: float,
    start_date: str,
    end_date: str,
    timeout: int = 30,
) -> dict[str, Any]:
    """Fetch daily agroclimatology data (YYYYMMDD dates) from NASA POWER."""
    params = {
        "parameters": ",".join(NASA_PARAMETERS),
        "community": "AG",
        "longitude": round(longitude, 4),
        "latitude": round(latitude, 4),
        "start": start_date,
        "end": end_date,
        "format": "JSON",
    }
    response = session.get(NASA_BASE_URL, params=params, timeout=timeout)
    response.raise_for_status()
    return response.json()


def _clean_value(value: Any, fill_value: float) -> float | None:
    if value is None or value == fill_value:
        return None
    return float(value)


def transform_nasa_to_records(
    location: dict[str, Any],
    payload: dict[str, Any],
    ingested_at: str,
) -> list[dict[str, Any]]:
    """Flatten NASA POWER parameter-by-date response into JSONL records."""
    param_data = payload["properties"]["parameter"]
    fill_value = float(payload.get("header", {}).get("fill_value", -999.0))
    dates = sorted(param_data.get("T2M", {}).keys())

    records: list[dict[str, Any]] = []
    for raw_date in dates:
        iso_date = f"{raw_date[:4]}-{raw_date[4:6]}-{raw_date[6:8]}"
        records.append(
            {
                "source": "nasa_power",
                "ingested_at": ingested_at,
                "location_id": location["location_id"],
                "location_name": location["name"],
                "region": location["region"],
                "state": location["state"],
                "country": location["country"],
                "latitude": location["latitude"],
                "longitude": location["longitude"],
                "primary_crops": location["primary_crops"],
                "observation_date": iso_date,
                "temp_mean_c": _clean_value(param_data.get("T2M", {}).get(raw_date), fill_value),
                "temp_max_c": _clean_value(param_data.get("T2M_MAX", {}).get(raw_date), fill_value),
                "temp_min_c": _clean_value(param_data.get("T2M_MIN", {}).get(raw_date), fill_value),
                "precip_mm": _clean_value(
                    param_data.get("PRECTOTCORR", {}).get(raw_date), fill_value
                ),
                "relative_humidity_pct": _clean_value(
                    param_data.get("RH2M", {}).get(raw_date), fill_value
                ),
                "solar_radiation_mj_m2_day": _clean_value(
                    param_data.get("ALLSKY_SFC_SW_DWN", {}).get(raw_date), fill_value
                ),
                "wind_speed_2m_ms": _clean_value(
                    param_data.get("WS2M", {}).get(raw_date), fill_value
                ),
            }
        )
    return records


def run_ingestion(
    locations_path: Path = LOCATIONS_PATH,
    output_dir: Path = OUTPUT_DIR,
    days: int = 30,
    lag_days: int = 3,
    session: requests.Session | None = None,
) -> Path:
    """Ingest historical daily NASA POWER data for all configured locations."""
    locations = load_locations(locations_path)
    now = datetime.now(timezone.utc)
    end_dt = now - timedelta(days=lag_days)
    start_dt = end_dt - timedelta(days=days - 1)
    start_str = start_dt.strftime("%Y%m%d")
    end_str = end_dt.strftime("%Y%m%d")
    ingested_at = now.isoformat()
    output_path = output_dir / f"nasa_power_daily_{now.strftime('%Y-%m-%d')}.jsonl"

    http = session or build_nasa_session()
    all_records: list[dict[str, Any]] = []
    failed_locations: list[str] = []

    for location in locations:
        loc_id = location["location_id"]
        try:
            logger.info("Fetching NASA POWER data (%s to %s) for %s", start_str, end_str, loc_id)
            payload = fetch_nasa_daily(
                http, location["latitude"], location["longitude"], start_str, end_str
            )
            records = transform_nasa_to_records(location, payload, ingested_at)
            all_records.extend(records)
            logger.info("Collected %d daily records for %s", len(records), loc_id)
        except Exception as exc:
            logger.error("Failed for %s: %s", loc_id, exc)
            failed_locations.append(loc_id)

    if not all_records:
        raise RuntimeError(
            f"No NASA POWER records ingested. Failed locations: {failed_locations}"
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
        logger.error("NASA POWER ingestion aborted: %s", exc)
        return 1


if __name__ == "__main__":
    sys.exit(main())