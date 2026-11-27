"""Offline tests for partition paths, JSONL and Parquet writing (no real S3 needed)."""
from __future__ import annotations

import io
import json
from typing import Any

import pyarrow.parquet as pq

from weather_pipeline.storage import (
    object_key,
    parquet_object_key,
    write_jsonl,
    write_parquet,
)


class FakeS3Client:
    """Minimal boto3-like client that records put_object calls."""

    def __init__(self) -> None:
        self.calls: list[dict[str, Any]] = []

    def put_object(self, **kwargs: Any) -> dict[str, str]:
        self.calls.append(kwargs)
        return {"ETag": "fake"}


def test_object_key_uses_hive_partitions() -> None:
    key = object_key("Cairo", "2026-11-26T17:00:00+00:00", "20261126T170000Z.jsonl")
    assert key == (
        "weather/city=Cairo/date=2026-11-26/hour=17/20261126T170000Z.jsonl"
    )


def test_object_key_normalizes_zulu_and_naive_timestamps() -> None:
    zulu = object_key("Giza", "2026-11-26T23:30:00Z", "a.jsonl")
    naive = object_key("Giza", "2026-11-26T23:30:00", "a.jsonl")
    assert zulu == naive == "weather/city=Giza/date=2026-11-26/hour=23/a.jsonl"


def test_write_jsonl_writes_single_object_with_one_line_per_row() -> None:
    client = FakeS3Client()
    rows = [{"city": "Cairo", "temperature_c": 20.7}, {"city": "Cairo", "temperature_c": 21.1}]
    count = write_jsonl(client, "weather-raw", "weather/city=Cairo/a.jsonl", rows)

    assert count == 2
    assert len(client.calls) == 1
    call = client.calls[0]
    assert call["Bucket"] == "weather-raw"
    assert call["Key"] == "weather/city=Cairo/a.jsonl"
    lines = call["Body"].decode("utf-8").splitlines()
    assert [json.loads(line) for line in lines] == rows


def test_parquet_object_key_uses_city_partition() -> None:
    assert parquet_object_key("Cairo", "a.parquet") == "parquet/city=Cairo/a.parquet"


def test_write_parquet_writes_parquet_without_partition_column() -> None:
    client = FakeS3Client()
    rows = [{"city": "Cairo", "temperature_c": 20.7}, {"city": "Cairo", "temperature_c": 21.1}]
    count = write_parquet(client, "weather-raw", "parquet/city=Cairo/a.parquet", rows)

    assert count == 2
    assert len(client.calls) == 1
    call = client.calls[0]
    assert call["Bucket"] == "weather-raw"
    assert call["Key"] == "parquet/city=Cairo/a.parquet"
    table = pq.read_table(io.BytesIO(call["Body"]))
    assert table.to_pylist() == [
        {"temperature_c": 20.7},
        {"temperature_c": 21.1},
    ]
