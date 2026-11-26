"""Environment-driven configuration and city list loading."""
from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

import yaml
from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[2]


@dataclass(frozen=True)
class City:
    """One city to poll."""

    name: str
    latitude: float
    longitude: float


@dataclass(frozen=True)
class Settings:
    """Runtime settings loaded from the environment (or .env)."""

    kafka_bootstrap_servers: str
    topic: str
    group_id: str
    poll_interval: int
    api_timeout: float
    api_retries: int
    endpoint_url: str | None
    bucket: str
    access_key: str
    secret_key: str
    region: str
    dead_letter: Path


def load_settings() -> Settings:
    """Read .env (if present) and environment variables into Settings."""
    load_dotenv(ROOT / ".env")
    endpoint = os.getenv("S3_ENDPOINT_URL", "http://localhost:9000").strip()
    return Settings(
        kafka_bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
        topic=os.getenv("KAFKA_TOPIC", "weather.raw"),
        group_id=os.getenv("KAFKA_GROUP_ID", "weather-consumer-v1"),
        poll_interval=int(os.getenv("POLL_INTERVAL_SECONDS", "60")),
        api_timeout=float(os.getenv("API_TIMEOUT_SECONDS", "10")),
        api_retries=int(os.getenv("API_RETRIES", "3")),
        endpoint_url=endpoint or None,  # empty endpoint means real AWS S3
        bucket=os.getenv("S3_BUCKET", "weather-raw"),
        access_key=os.getenv("S3_ACCESS_KEY", ""),
        secret_key=os.getenv("S3_SECRET_KEY", ""),
        region=os.getenv("S3_REGION", "us-east-1"),
        dead_letter=ROOT / os.getenv("DEAD_LETTER_PATH", "data/dead_letter.jsonl"),
    )


def load_cities(path: Path | None = None) -> list[City]:
    """Load cities from config/cities.yaml."""
    config_path = path or ROOT / "config" / "cities.yaml"
    data = yaml.safe_load(config_path.read_text(encoding="utf-8")) or {}
    return [
        City(
            name=str(item["name"]),
            latitude=float(item["latitude"]),
            longitude=float(item["longitude"]),
        )
        for item in data["cities"]
    ]
