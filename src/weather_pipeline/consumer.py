"""Consume weather messages and write partitioned JSONL and Parquet batches to storage."""
from __future__ import annotations

import json
import logging
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from kafka import KafkaConsumer

from .settings import Settings, load_settings
from .storage import make_client, object_key, parquet_object_key, write_jsonl, write_parquet

log = logging.getLogger("weather.consumer")
REQUIRED_FIELDS = (
    "city",
    "latitude",
    "longitude",
    "temperature_c",
    "humidity_pct",
    "wind_kmh",
    "precipitation_mm",
    "observed_at",
    "ingested_at",
)


def is_valid(message: Any) -> bool:
    """Check that a decoded message has all fields with usable values."""
    if not isinstance(message, dict) or any(field not in message for field in REQUIRED_FIELDS):
        return False
    return (
        isinstance(message["city"], str)
        and bool(message["city"])
        and all(isinstance(message[field], (int, float)) for field in REQUIRED_FIELDS[1:7])
        and isinstance(message["observed_at"], str)
        and isinstance(message["ingested_at"], str)
    )


def dead_letter(path: Path, raw: str, reason: str) -> None:
    """Append an unparseable message to a local dead-letter file."""
    path.parent.mkdir(parents=True, exist_ok=True)
    record = {
        "failed_at": datetime.now(timezone.utc).isoformat(),
        "error": reason,
        "raw": raw,
    }
    with path.open("a", encoding="utf-8") as handle:
        handle.write(json.dumps(record, ensure_ascii=False) + "\n")


def build_consumer(settings: Settings) -> KafkaConsumer:
    """Create a consumer that commits offsets manually, after successful writes."""
    return KafkaConsumer(
        settings.topic,
        bootstrap_servers=settings.kafka_bootstrap_servers,
        group_id=settings.group_id,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        value_deserializer=lambda value: value.decode("utf-8"),
    )


def main() -> None:
    """Poll batches, store them, then commit offsets."""
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    settings = load_settings()
    consumer = build_consumer(settings)
    client = make_client(settings)
    log.info("consumer started: topic=%s bucket=%s", settings.topic, settings.bucket)
    try:
        while True:
            batches = consumer.poll(timeout_ms=1000, max_records=100)
            if not batches:
                continue

            groups: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
            for records in batches.values():
                for record in records:
                    raw = record.value or ""
                    try:
                        message = json.loads(raw)
                        if not is_valid(message):
                            raise ValueError("missing or invalid fields")
                    except (ValueError, TypeError) as exc:
                        log.warning("dead-lettering message: %s", exc)
                        dead_letter(settings.dead_letter, raw, str(exc))
                        continue
                    groups[(message["city"], message["observed_at"])].append(message)

            filename = f"{datetime.now(timezone.utc):%Y%m%dT%H%M%S%fZ}.jsonl"
            parquet_filename = filename.replace(".jsonl", ".parquet")
            try:
                for (city, observed_at), rows in groups.items():
                    key = object_key(city, observed_at, filename)
                    count = write_jsonl(client, settings.bucket, key, rows)
                    log.info("wrote %d rows to s3://%s/%s", count, settings.bucket, key)
                    parquet_key = parquet_object_key(city, parquet_filename)
                    count = write_parquet(client, settings.bucket, parquet_key, rows)
                    log.info("wrote %d rows to s3://%s/%s", count, settings.bucket, parquet_key)
            except Exception:
                log.exception("storage write failed; offsets not committed (restart to retry)")
                break
            consumer.commit()  # only after every file in the batch was written
    except KeyboardInterrupt:
        log.info("consumer stopped")
    except Exception:
        log.exception("consumer stopped unexpectedly")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
