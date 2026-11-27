"""S3-compatible storage helpers (MinIO locally, real S3 later)."""
from __future__ import annotations

import io
import json
from datetime import datetime, timezone
from typing import Any, Protocol

import boto3
import pyarrow as pa
import pyarrow.parquet as pq
from botocore.config import Config

from .settings import Settings

PARQUET_PREFIX = "parquet/"
PARTITION_FIELD = "city"


class S3Client(Protocol):
    """The small part of the boto3 S3 client that we use."""

    def put_object(self, **kwargs: Any) -> Any: ...


def make_client(settings: Settings) -> Any:
    """Build a boto3 S3 client pointing at MinIO or, with no endpoint, AWS S3."""
    options: dict[str, Any] = {
        "aws_access_key_id": settings.access_key,
        "aws_secret_access_key": settings.secret_key,
        "region_name": settings.region,
    }
    if settings.endpoint_url:
        options["endpoint_url"] = settings.endpoint_url
        options["config"] = Config(signature_version="s3v4")
    return boto3.client("s3", **options)


def object_key(city: str, observed_at: str, filename: str) -> str:
    """Build a Hive-partitioned key: weather/city=../date=../hour=../<file>."""
    when = datetime.fromisoformat(observed_at.replace("Z", "+00:00"))
    if when.tzinfo is None:
        when = when.replace(tzinfo=timezone.utc)
    when = when.astimezone(timezone.utc)
    return f"weather/city={city}/date={when:%Y-%m-%d}/hour={when:%H}/{filename}"


def write_jsonl(client: S3Client, bucket: str, key: str, rows: list[dict[str, Any]]) -> int:
    """Write one batch as a single newline-delimited JSON object."""
    body = "".join(json.dumps(row, ensure_ascii=False) + "\n" for row in rows)
    client.put_object(Bucket=bucket, Key=key, Body=body.encode("utf-8"))
    return len(rows)


def parquet_object_key(city: str, filename: str) -> str:
    """Build a city-partitioned key: parquet/city=<city>/<file>."""
    return f"{PARQUET_PREFIX}{PARTITION_FIELD}={city}/{filename}"


def write_parquet(client: S3Client, bucket: str, key: str, rows: list[dict[str, Any]]) -> int:
    """Write one batch as Parquet, leaving the city partition column out of the data."""
    data = [
        {name: value for name, value in row.items() if name != PARTITION_FIELD}
        for row in rows
    ]
    buffer = io.BytesIO()
    pq.write_table(pa.Table.from_pylist(data), buffer)
    client.put_object(Bucket=bucket, Key=key, Body=buffer.getvalue())
    return len(rows)
