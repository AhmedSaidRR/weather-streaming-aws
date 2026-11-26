"""Fetch and normalize Open-Meteo current weather data."""
from __future__ import annotations

import time
from datetime import datetime, timezone
from typing import Any

import requests

BASE_URL = "https://api.open-meteo.com/v1/forecast"
CURRENT_FIELDS = "temperature_2m,relative_humidity_2m,wind_speed_10m,precipitation"


class WeatherAPIError(Exception):
    """Raised when the API cannot be reached or returns unusable data."""


def build_params(latitude: float, longitude: float) -> dict[str, Any]:
    """Build query parameters; timezone=UTC makes observed_at unambiguous."""
    return {
        "latitude": latitude,
        "longitude": longitude,
        "current": CURRENT_FIELDS,
        "timezone": "UTC",
    }


def fetch_current(
    latitude: float,
    longitude: float,
    timeout: float = 10,
    retries: int = 3,
) -> dict[str, Any]:
    """GET the current-weather payload with a timeout and linear-backoff retries."""
    params = build_params(latitude, longitude)
    last_error: Exception | None = None
    for attempt in range(1, max(1, retries) + 1):
        try:
            response = requests.get(BASE_URL, params=params, timeout=timeout)
            response.raise_for_status()
            return response.json()
        except (requests.RequestException, ValueError) as exc:
            last_error = exc
            if attempt < retries:
                time.sleep(attempt)
    raise WeatherAPIError(f"Open-Meteo request failed after {retries} attempts: {last_error}")


def parse_current(
    payload: dict[str, Any],
    city: str,
    latitude: float,
    longitude: float,
    ingested_at: datetime | None = None,
) -> dict[str, Any]:
    """Convert an API payload into the flat Kafka message schema."""
    try:
        current = payload["current"]
        observed = datetime.fromisoformat(str(current["time"]))
        return {
            "city": city,
            "latitude": latitude,
            "longitude": longitude,
            "temperature_c": float(current["temperature_2m"]),
            "humidity_pct": float(current["relative_humidity_2m"]),
            "wind_kmh": float(current["wind_speed_10m"]),
            "precipitation_mm": float(current["precipitation"]),
            "observed_at": observed.replace(tzinfo=timezone.utc).isoformat(),
            "ingested_at": (ingested_at or datetime.now(timezone.utc)).isoformat(),
        }
    except (KeyError, TypeError, ValueError) as exc:
        raise WeatherAPIError(f"unexpected Open-Meteo payload for {city}: {exc}") from exc
