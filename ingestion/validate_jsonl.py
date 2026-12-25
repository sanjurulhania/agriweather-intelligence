from __future__ import annotations

import json
import sys
from collections import Counter
from datetime import datetime
from pathlib import Path
from typing import Any

PROJECT_ROOT = Path(__file__).resolve().parent.parent
NOAA_DIR = PROJECT_ROOT / "data" / "raw" / "noaa"
LOCATIONS_PATH = PROJECT_ROOT / "config" / "locations.json"

REQUIRED_FIELDS = (
    "source",
    "ingested_at",
    "location_id",
    "latitude",
    "longitude",
    "start_time",
    "end_time",
    "temperature",
    "temperature_unit",
)
OPTIONAL_METRICS = ("dewpoint_c", "relative_humidity_pct", "precip_probability_pct")


def get_latest_jsonl(directory: Path = NOAA_DIR) -> Path:
    files = sorted(directory.glob("noaa_hourly_*.jsonl"))
    if not files:
        raise FileNotFoundError(f"No NOAA JSONL files found in {directory}")
    return files[-1]


def validate_noaa_jsonl(
    jsonl_path: Path,
    expected_locations: set[str] | None = None,
) -> tuple[dict[str, Any], list[str]]:
    errors: list[str] = []
    seen_keys: set[tuple[str, str]] = set()
    location_counts: Counter[str] = Counter()
    null_counts: Counter[str] = Counter()
    temps: list[float] = []
    total_records = 0

    with jsonl_path.open("r", encoding="utf-8") as fh:
        for line_no, raw_line in enumerate(fh, start=1):
            line = raw_line.strip()
            if not line:
                errors.append(f"Line {line_no}: empty line")
                continue

            try:
                rec = json.loads(line)
            except json.JSONDecodeError as exc:
                errors.append(f"Line {line_no}: invalid JSON ({exc})")
                continue

            if not isinstance(rec, dict):
                errors.append(f"Line {line_no}: expected JSON object")
                continue

            total_records += 1

            for field in REQUIRED_FIELDS:
                if rec.get(field) is None or rec.get(field) == "":
                    errors.append(f"Line {line_no}: missing/empty '{field}'")

            loc_id = rec.get("location_id")
            start_time = rec.get("start_time")
            end_time = rec.get("end_time")

            if loc_id:
                location_counts[loc_id] += 1

            if loc_id and start_time:
                key = (loc_id, start_time)
                if key in seen_keys:
                    errors.append(f"Line {line_no}: duplicate key {key}")
                seen_keys.add(key)

            if start_time and end_time:
                try:
                    start_dt = datetime.fromisoformat(start_time)
                    end_dt = datetime.fromisoformat(end_time)
                    if start_dt >= end_dt:
                        errors.append(f"Line {line_no}: start_time >= end_time")
                except ValueError:
                    errors.append(f"Line {line_no}: invalid ISO timestamp")

            lat = rec.get("latitude")
            lon = rec.get("longitude")
            if isinstance(lat, (int, float)) and not (-90 <= lat <= 90):
                errors.append(f"Line {line_no}: latitude out of range ({lat})")
            if isinstance(lon, (int, float)) and not (-180 <= lon <= 180):
                errors.append(f"Line {line_no}: longitude out of range ({lon})")

            temp = rec.get("temperature")
            unit = rec.get("temperature_unit")
            if isinstance(temp, (int, float)):
                temps.append(float(temp))
                if unit == "F" and not (-60 <= temp <= 140):
                    errors.append(f"Line {line_no}: temperature(F) out of range ({temp})")
                elif unit == "C" and not (-50 <= temp <= 60):
                    errors.append(f"Line {line_no}: temperature(C) out of range ({temp})")

            rh = rec.get("relative_humidity_pct")
            if rh is not None and not (0 <= rh <= 100):
                errors.append(f"Line {line_no}: relative_humidity_pct out of range ({rh})")

            precip = rec.get("precip_probability_pct")
            if precip is not None and not (0 <= precip <= 100):
                errors.append(f"Line {line_no}: precip_probability_pct out of range ({precip})")

            for metric in OPTIONAL_METRICS:
                if rec.get(metric) is None:
                    null_counts[metric] += 1

    if expected_locations is not None:
        missing = sorted(expected_locations - set(location_counts))
        if missing:
            errors.append(f"Missing configured locations: {missing}")

    summary = {
        "file": str(jsonl_path),
        "total_records": total_records,
        "location_counts": dict(sorted(location_counts.items())),
        "null_counts": {m: null_counts[m] for m in OPTIONAL_METRICS},
        "temp_min": min(temps) if temps else None,
        "temp_max": max(temps) if temps else None,
    }
    return summary, errors


def main() -> int:
    jsonl_path = Path(sys.argv[1]) if len(sys.argv) > 1 else get_latest_jsonl()
    with LOCATIONS_PATH.open("r", encoding="utf-8") as fh:
        expected_locations = {loc["location_id"] for loc in json.load(fh)}

    summary, errors = validate_noaa_jsonl(jsonl_path, expected_locations)
    print(json.dumps(summary, indent=2))

    if errors:
        print(f"\nVALIDATION FAILED ({len(errors)} errors):")
        for err in errors[:20]:
            print(f"  - {err}")
        return 1

    print("\nVALIDATION PASSED: 0 errors")
    return 0


if __name__ == "__main__":
    sys.exit(main())