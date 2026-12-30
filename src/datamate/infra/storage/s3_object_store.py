"""S3 / MinIO ObjectStore implementation adhering to DataMate's ObjectStore Protocol.

Uses lazy `boto3` import so local/unit environments remain lightweight while production
deployments run seamlessly against self-hosted MinIO or S3-compatible object storage.
Maintains a local read-through cache directory so DuckDB/PyArrow can open immutable Gold
and Silver files via `resolve_path()` without leaving dangling network handles.
"""

from __future__ import annotations

import hashlib
import os
import shutil
import tempfile
from pathlib import Path
from typing import Any


def _normalize_key(key: str) -> str:
    norm = key.replace("\\", "/").lstrip("/")
    if not norm or ".." in norm.split("/"):
        raise ValueError(f"Path traversal or empty key blocked in S3ObjectStore: {key!r}")
    return norm


class S3ObjectStore:
    """S3/MinIO ObjectStore with atomic local read-through cache for DuckDB/Parquet files."""

    def __init__(
        self,
        *,
        bucket: str,
        endpoint_url: str | None = None,
        access_key: str | None = None,
        secret_key: str | None = None,
        region_name: str = "us-east-1",
        cache_dir: Path | None = None,
        auto_create_bucket: bool = True,
        client: Any | None = None,
    ) -> None:
        self.bucket = bucket
        self.endpoint_url = endpoint_url
        self.region_name = region_name
        self.cache_dir = (cache_dir or Path(tempfile.gettempdir()) / "datamate_s3_cache").resolve()
        self.cache_dir.mkdir(parents=True, exist_ok=True)

        if client is not None:
            self._client = client
        else:
            try:
                import boto3
                from botocore.config import Config as BotoConfig
            except ImportError as exc:
                raise ImportError(
                    "S3ObjectStore requires `boto3`. Install with: pip install 'datamate[infra]'"
                ) from exc

            self._client = boto3.client(
                "s3",
                endpoint_url=endpoint_url,
                aws_access_key_id=access_key,
                aws_secret_access_key=secret_key,
                region_name=region_name,
                config=BotoConfig(
                    signature_version="s3v4",
                    s3={"addressing_style": "path"},
                    retries={"max_attempts": 3, "mode": "standard"},
                ),
            )

        if auto_create_bucket:
            self._ensure_bucket()

    def _ensure_bucket(self) -> None:
        try:
            self._client.head_bucket(Bucket=self.bucket)
        except Exception:
            try:
                self._client.create_bucket(Bucket=self.bucket)
            except Exception as exc:
                # Race condition if bucket was created concurrently is safe to ignore
                if "BucketAlreadyOwnedByYou" not in str(exc) and "BucketAlreadyExists" not in str(exc):
                    raise

    def _cache_path(self, norm_key: str) -> Path:
        target = (self.cache_dir / self.bucket / norm_key).resolve()
        root = (self.cache_dir / self.bucket).resolve()
        if target != root and root not in target.parents:
            raise ValueError(f"Cache path escapes cache root: {norm_key!r}")
        return target

    def _write_cache_atomic(self, norm_key: str, data: bytes) -> Path:
        target = self._cache_path(norm_key)
        target.parent.mkdir(parents=True, exist_ok=True)
        fd, tmp = tempfile.mkstemp(dir=target.parent, prefix=".tmp_s3_")
        try:
            with os.fdopen(fd, "wb") as f:
                f.write(data)
            os.replace(tmp, target)
        except Exception:
            if os.path.exists(tmp):
                os.unlink(tmp)
            raise
        return target

    def put_bytes(self, key: str, data: bytes) -> str:
        norm = _normalize_key(key)
        digest = hashlib.sha256(data).hexdigest()
        self._client.put_object(
            Bucket=self.bucket,
            Key=norm,
            Body=data,
            Metadata={"sha256": digest},
        )
        self._write_cache_atomic(norm, data)
        return digest

    def put_file(self, key: str, src_path: Path) -> str:
        norm = _normalize_key(key)
        h = hashlib.sha256()
        with open(src_path, "rb") as f:
            while True:
                chunk = f.read(1024 * 1024)
                if not chunk:
                    break
                h.update(chunk)
        digest = h.hexdigest()
        with open(src_path, "rb") as f:
            self._client.put_object(
                Bucket=self.bucket,
                Key=norm,
                Body=f,
                Metadata={"sha256": digest},
            )
        # Mirror into local cache atomically
        target = self._cache_path(norm)
        target.parent.mkdir(parents=True, exist_ok=True)
        fd, tmp = tempfile.mkstemp(dir=target.parent, prefix=".tmp_s3_")
        os.close(fd)
        try:
            shutil.copy2(src_path, tmp)
            os.replace(tmp, target)
        except Exception:
            if os.path.exists(tmp):
                os.unlink(tmp)
            raise
        return digest

    def get_bytes(self, key: str) -> bytes:
        norm = _normalize_key(key)
        resp = self._client.get_object(Bucket=self.bucket, Key=norm)
        body = resp["Body"].read()
        self._write_cache_atomic(norm, body)
        return body

    def resolve_path(self, key: str) -> Path:
        norm = _normalize_key(key)
        cached = self._cache_path(norm)
        if cached.is_file():
            return cached
        data = self.get_bytes(norm)
        return self._write_cache_atomic(norm, data)

    def exists(self, key: str) -> bool:
        norm = _normalize_key(key)
        try:
            self._client.head_object(Bucket=self.bucket, Key=norm)
            return True
        except Exception:
            return False

    def list_prefix(self, prefix: str) -> list[str]:
        norm = _normalize_key(prefix)
        keys: list[str] = []
        continuation: str | None = None
        while True:
            kwargs: dict[str, Any] = {"Bucket": self.bucket, "Prefix": norm}
            if continuation:
                kwargs["ContinuationToken"] = continuation
            resp = self._client.list_objects_v2(**kwargs)
            for item in resp.get("Contents", []):
                keys.append(str(item["Key"]))
            if not resp.get("IsTruncated"):
                break
            continuation = resp.get("NextContinuationToken")
        return sorted(keys)

    def delete_key(self, key: str) -> bool:
        norm = _normalize_key(key)
        existed = self.exists(norm)
        if existed:
            self._client.delete_object(Bucket=self.bucket, Key=norm)
        cached = self._cache_path(norm)
        if cached.is_file():
            cached.unlink()
        return existed

    def delete_prefix(self, prefix: str) -> int:
        norm = _normalize_key(prefix)
        keys = self.list_prefix(norm)
        deleted = 0
        for i in range(0, len(keys), 1000):
            batch = keys[i : i + 1000]
            self._client.delete_objects(
                Bucket=self.bucket,
                Delete={"Objects": [{"Key": k} for k in batch], "Quiet": True},
            )
            deleted += len(batch)
        # Clean local cache subtree too
        cache_target = self._cache_path(norm)
        if cache_target.is_dir():
            shutil.rmtree(cache_target, ignore_errors=True)
        elif cache_target.is_file():
            cache_target.unlink(missing_ok=True)
        return deleted
