from __future__ import annotations

import json
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from ingestion.noaa_ingest import (
    fetch_hourly_forecast,
    fetch_point_metadata,
    load_locations,
    run_ingestion,
    transform_periods_to_records,
    write_jsonl,
)
from ingestion.validate_jsonl import validate_noaa_jsonl


SAMPLE_LOCATION = {
    "location_id": "fresno_ca",
    "name": "Fresno, CA",
    "region": "Central Valley",
    "state": "CA",
    "country": "US",
    "latitude": 36.7378123,
    "longitude": -119.7871456,
    "primary_crops": ["almonds", "grapes"],
}

SAMPLE_POINT_PROPS = {
    "gridId": "HNX",
    "gridX": 52,
    "gridY": 100,
    "timeZone": "America/Los_Angeles",
    "forecastHourly": "https://api.weather.gov/gridpoints/HNX/52,100/forecast/hourly",
}

SAMPLE_PERIODS = [
    {
        "number": 1,
        "startTime": "2026-12-25T10:00:00-08:00",
        "endTime": "2026-12-25T11:00:00-08:00",
        "isDaytime": True,
        "temperature": 45,
        "temperatureUnit": "F",
        "dewpoint": {"value": 7.2},
        "relativeHumidity": {"value": 100},
        "probabilityOfPrecipitation": {"value": 38},
        "windSpeed": "5 mph",
        "windDirection": "ESE",
        "shortForecast": "Cloudy",
        "detailedForecast": "",
    },
    {
        "number": 2,
        "startTime": "2026-12-25T11:00:00-08:00",
        "endTime": "2026-12-25T12:00:00-08:00",
        "isDaytime": True,
        "temperature": 47,
        "temperatureUnit": "F",
        "dewpoint": None,
        "relativeHumidity": {},
        "windSpeed": "6 mph",
        "windDirection": "SE",
        "shortForecast": "Mostly Cloudy",
        "detailedForecast": "",
    },
]


def _mock_response(payload: dict) -> MagicMock:
    resp = MagicMock()
    resp.json.return_value = payload
    resp.raise_for_status.return_value = None
    return resp


def test_load_locations_valid(tmp_path: Path) -> None:
    cfg = tmp_path / "locations.json"
    cfg.write_text(json.dumps([SAMPLE_LOCATION]), encoding="utf-8")
    assert load_locations(cfg) == [SAMPLE_LOCATION]


def test_load_locations_empty_raises(tmp_path: Path) -> None:
    cfg = tmp_path / "locations.json"
    cfg.write_text("[]", encoding="utf-8")
    with pytest.raises(ValueError, match="non-empty list"):
        load_locations(cfg)


def test_fetch_point_metadata_rounds_coordinates() -> None:
    session = MagicMock()
    session.get.return_value = _mock_response({"properties": SAMPLE_POINT_PROPS})

    result = fetch_point_metadata(session, 36.7378123, -119.7871456)

    assert result == SAMPLE_POINT_PROPS
    called_url = session.get.call_args.args[0]
    assert called_url.endswith("/points/36.7378,-119.7871")


def test_fetch_hourly_forecast_returns_periods() -> None:
    session = MagicMock()
    session.get.return_value = _mock_response({"properties": {"periods": SAMPLE_PERIODS}})

    periods = fetch_hourly_forecast(session, SAMPLE_POINT_PROPS["forecastHourly"])
    assert len(periods) == 2
    assert periods[0]["temperature"] == 45


def test_transform_periods_handles_missing_nested_fields() -> None:
    records = transform_periods_to_records(
        SAMPLE_LOCATION, SAMPLE_POINT_PROPS, SAMPLE_PERIODS, "2026-12-25T18:00:00+00:00"
    )
    assert len(records) == 2
    assert records[0]["source"] == "noaa_nws"
    assert records[0]["dewpoint_c"] == 7.2
    assert records[0]["relative_humidity_pct"] == 100
    assert records[0]["precip_probability_pct"] == 38

    assert records[1]["dewpoint_c"] is None
    assert records[1]["relative_humidity_pct"] is None
    assert records[1]["precip_probability_pct"] is None


def test_write_and_validate_jsonl_passes(tmp_path: Path) -> None:
    records = transform_periods_to_records(
        SAMPLE_LOCATION, SAMPLE_POINT_PROPS, SAMPLE_PERIODS, "2026-12-25T18:00:00+00:00"
    )
    out = tmp_path / "noaa_hourly_2026-12-25.jsonl"
    write_jsonl(records, out)

    summary, errors = validate_noaa_jsonl(out, expected_locations={"fresno_ca"})
    assert errors == []
    assert summary["total_records"] == 2
    assert summary["location_counts"] == {"fresno_ca": 2}
    assert summary["null_counts"] == {
        "dewpoint_c": 1,
        "relative_humidity_pct": 1,
        "precip_probability_pct": 1,
    }


def test_validate_jsonl_detects_duplicates_and_bad_ranges(tmp_path: Path) -> None:
    records = transform_periods_to_records(
        SAMPLE_LOCATION, SAMPLE_POINT_PROPS, [SAMPLE_PERIODS[0]], "2026-12-25T18:00:00+00:00"
    )
    dup = dict(records[0], relative_humidity_pct=150)
    out = tmp_path / "bad.jsonl"
    write_jsonl([records[0], dup], out)

    _, errors = validate_noaa_jsonl(out, expected_locations={"fresno_ca", "wichita_ks"})
    assert any("duplicate key" in e for e in errors)
    assert any("relative_humidity_pct out of range" in e for e in errors)
    assert any("Missing configured locations" in e for e in errors)


def test_run_ingestion_writes_output_file(tmp_path: Path) -> None:
    cfg = tmp_path / "locations.json"
    cfg.write_text(json.dumps([SAMPLE_LOCATION]), encoding="utf-8")
    out_dir = tmp_path / "raw"

    session = MagicMock()
    session.get.side_effect = [
        _mock_response({"properties": SAMPLE_POINT_PROPS}),
        _mock_response({"properties": {"periods": SAMPLE_PERIODS}}),
    ]

    output_path = run_ingestion(locations_path=cfg, output_dir=out_dir, session=session)
    assert output_path.exists()
    lines = output_path.read_text(encoding="utf-8").strip().splitlines()
    assert len(lines) == 2


def test_run_ingestion_raises_when_all_locations_fail(tmp_path: Path) -> None:
    cfg = tmp_path / "locations.json"
    cfg.write_text(json.dumps([SAMPLE_LOCATION]), encoding="utf-8")

    session = MagicMock()
    session.get.side_effect = RuntimeError("network down")

    with pytest.raises(RuntimeError, match="No NOAA records ingested"):
        run_ingestion(locations_path=cfg, output_dir=tmp_path / "raw", session=session)