"""One-off smoke test: write a Parquet object to real AWS S3 and read it back.

This script deliberately never prints credentials or the settings object.
Run with: PYTHONPATH=src python scripts/smoke_parquet_s3.py
"""
from __future__ import annotations

import io
import sys
from datetime import datetime, timezone
from typing import Any

import pyarrow.parquet as pq
from botocore.exceptions import ClientError

from weather_pipeline.settings import load_settings
from weather_pipeline.storage import make_client, write_parquet

CITY = "Cairo"
EXPECTED_ROWS = 3
FIELDS = (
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


def build_rows(now: datetime) -> list[dict[str, Any]]:
    """Build three obviously fake Cairo observations with the consumer's fields."""
    stamp = now.isoformat()
    return [
        {
            "city": CITY,
            "latitude": 1.111111,
            "longitude": 2.222222,
            "temperature_c": 111.0 + index,
            "humidity_pct": 33 + index,
            "wind_kmh": 44.0 + index,
            "precipitation_mm": 55.5 + index,
            "observed_at": stamp,
            "ingested_at": stamp,
        }
        for index in range(EXPECTED_ROWS)
    ]


ROWS = build_rows(datetime.now(timezone.utc))


def verify(client: Any, bucket: str, key: str) -> dict[str, Any]:
    """Read the object back and check row count, columns and temperature values."""
    body = client.get_object(Bucket=bucket, Key=key)["Body"].read()
    table = pq.read_table(io.BytesIO(body))

    expected_columns = [field for field in FIELDS if field != "city"]
    if table.num_rows != EXPECTED_ROWS:
        raise AssertionError(f"expected {EXPECTED_ROWS} rows, found {table.num_rows}")
    if table.column_names != expected_columns:
        raise AssertionError(
            f"expected columns {expected_columns}, found {table.column_names}"
        )
    expected_temperatures = [row["temperature_c"] for row in ROWS]
    temperatures = table.column("temperature_c").to_pylist()
    if temperatures != expected_temperatures:
        raise AssertionError(
            f"expected temperature_c {expected_temperatures}, found {temperatures}"
        )

    return {
        "size_bytes": len(body),
        "num_rows": table.num_rows,
        "column_names": table.column_names,
        "column_types": [str(field.type) for field in table.schema],
    }


class StepFailure(Exception):
    """Wrap a boto3 error with the action that failed and a safe note."""

    def __init__(self, original: Exception, note: str) -> None:
        super().__init__(str(original))
        self.original = original
        self.note = note


def _is_access_denied(exc: ClientError) -> bool:
    return exc.response.get("Error", {}).get("Code") == "AccessDenied"


def _safe_message(exc: Exception, secret_values: tuple[str, ...]) -> str:
    message = str(exc)
    for value in secret_values:
        if value:
            message = message.replace(value, "<redacted>")
    return message


def main() -> int:
    settings = load_settings()
    if settings.endpoint_url:
        print("ERROR: S3_ENDPOINT_URL is set; this smoke test must use real AWS S3.")
        return 2
    if not settings.access_key or not settings.secret_key:
        print("ERROR: S3_ACCESS_KEY and S3_SECRET_KEY must be set for real AWS S3.")
        return 2

    secret_values = (settings.access_key, settings.secret_key)
    stamp = f"{datetime.now(timezone.utc):%Y%m%dT%H%M%S%fZ}"
    key = f"smoke-test/city={CITY}/smoke_{stamp}.parquet"
    client = make_client(settings)

    try:
        try:
            write_parquet(client, settings.bucket, key, ROWS)
        except ClientError as exc:
            if _is_access_denied(exc):
                raise StepFailure(
                    exc, "Failed action: put_object; missing permission: s3:PutObject"
                ) from exc
            raise
        try:
            summary = verify(client, settings.bucket, key)
        except ClientError as exc:
            if _is_access_denied(exc):
                raise StepFailure(
                    exc, "Failed action: get_object; missing permission: s3:GetObject"
                ) from exc
            raise
    except Exception as exc:
        original = exc.original if isinstance(exc, StepFailure) else exc
        print(
            f"SMOKE TEST FAILED: {type(original).__name__}: "
            f"{_safe_message(original, secret_values)}"
        )
        if isinstance(exc, StepFailure):
            print(exc.note)
        return 1

    print(f"Region: {settings.region}")
    print(f"Bucket: {settings.bucket}")
    print(f"Key: {key}")
    print(f"Size in bytes: {summary['size_bytes']}")
    print(f"Row count: {summary['num_rows']}")
    print("Columns:")
    for name, column_type in zip(summary["column_names"], summary["column_types"]):
        print(f"  {name}: {column_type}")
    print("SMOKE TEST PASSED")
    return 0


if __name__ == "__main__":
    sys.exit(main())
