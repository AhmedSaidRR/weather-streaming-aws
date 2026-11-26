"""Offline tests for Open-Meteo response parsing."""
from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path

import pytest

from weather_pipeline.api import WeatherAPIError, build_params, parse_current

SAMPLE = json.loads((Path(__file__).parent / "sample_response.json").read_text(encoding="utf-8"))


def test_build_params_requests_current_fields_in_utc() -> None:
    params = build_params(30.0444, 31.2357)
    assert params["latitude"] == 30.0444
    assert params["longitude"] == 31.2357
    assert params["timezone"] == "UTC"
    assert "temperature_2m" in params["current"]
    assert "precipitation" in params["current"]


def test_parse_current_maps_sample_to_message_schema() -> None:
    ingested = datetime(2026, 11, 26, 17, 1, tzinfo=timezone.utc)
    message = parse_current(SAMPLE, "Cairo", 30.0444, 31.2357, ingested)

    assert message == {
        "city": "Cairo",
        "latitude": 30.0444,
        "longitude": 31.2357,
        "temperature_c": 20.7,
        "humidity_pct": 59.0,
        "wind_kmh": 6.6,
        "precipitation_mm": 0.0,
        "observed_at": "2026-11-26T17:00:00+00:00",
        "ingested_at": "2026-11-26T17:01:00+00:00",
    }


def test_parse_current_raises_on_missing_field() -> None:
    broken = {"current": {"time": "2026-11-26T17:00"}}
    with pytest.raises(WeatherAPIError, match="unexpected Open-Meteo payload"):
        parse_current(broken, "Cairo", 30.0444, 31.2357)
