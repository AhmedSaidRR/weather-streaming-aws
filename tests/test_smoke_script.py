"""Offline test for the Parquet S3 smoke-test verifier (no network, no credentials)."""
from __future__ import annotations

import io
import sys
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))

from smoke_parquet_s3 import FIELDS, ROWS, verify  # noqa: E402
from weather_pipeline.storage import write_parquet  # noqa: E402


class FakeS3Client:
    """In-memory stand-in that stores put_object bytes and serves get_object."""

    def __init__(self) -> None:
        self.objects: dict[tuple[str, str], bytes] = {}

    def put_object(self, **kwargs: Any) -> dict[str, str]:
        self.objects[(kwargs["Bucket"], kwargs["Key"])] = kwargs["Body"]
        return {"ETag": "fake"}

    def get_object(self, **kwargs: Any) -> dict[str, Any]:
        body = self.objects[(kwargs["Bucket"], kwargs["Key"])]
        return {"Body": io.BytesIO(body)}


def test_verify_reads_back_parquet_written_by_smoke_script() -> None:
    client = FakeS3Client()
    bucket = "fake-bucket"
    key = "smoke-test/city=Cairo/smoke_fake.parquet"

    assert write_parquet(client, bucket, key, ROWS) == 3
    summary = verify(client, bucket, key)

    assert summary["num_rows"] == 3
    assert summary["size_bytes"] > 0
    assert summary["column_names"] == [field for field in FIELDS if field != "city"]
    assert len(summary["column_types"]) == len(summary["column_names"])
