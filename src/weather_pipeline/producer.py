"""Poll Open-Meteo and publish weather observations to Kafka."""
from __future__ import annotations

import json
import logging
import time

from kafka import KafkaProducer

from .api import WeatherAPIError, fetch_current, parse_current
from .settings import City, Settings, load_cities, load_settings

log = logging.getLogger("weather.producer")


def build_producer(settings: Settings) -> KafkaProducer:
    """Create a Kafka producer with JSON values and city-name keys."""
    return KafkaProducer(
        bootstrap_servers=settings.kafka_bootstrap_servers,
        key_serializer=lambda key: key.encode("utf-8"),
        value_serializer=lambda value: json.dumps(value).encode("utf-8"),
        acks="all",
        retries=3,
    )


def run_cycle(
    producer: KafkaProducer,
    settings: Settings,
    cities: list[City],
) -> int:
    """Fetch every city once; API failures are logged and skipped, never fatal."""
    sent = 0
    for city in cities:
        try:
            payload = fetch_current(
                city.latitude, city.longitude, settings.api_timeout, settings.api_retries
            )
            message = parse_current(payload, city.name, city.latitude, city.longitude)
        except WeatherAPIError as exc:
            log.warning("skipping %s: %s", city.name, exc)
            continue
        producer.send(settings.topic, key=city.name, value=message)
        sent += 1
    producer.flush(timeout=30)
    return sent


def main() -> None:
    """Run the polling loop until interrupted."""
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    settings = load_settings()
    cities = load_cities()
    producer = build_producer(settings)
    log.info(
        "producer started: topic=%s cities=%d interval=%ss",
        settings.topic,
        len(cities),
        settings.poll_interval,
    )
    try:
        while True:
            sent = run_cycle(producer, settings, cities)
            log.info("cycle complete: %d/%d messages sent", sent, len(cities))
            time.sleep(settings.poll_interval)
    except KeyboardInterrupt:
        log.info("producer stopped")
    finally:
        producer.close(timeout=10)


if __name__ == "__main__":
    main()
